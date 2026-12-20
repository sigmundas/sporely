"""R1 of the re-scoped desktop sync redesign: the desktop requires D6
option B (child ``row_version`` and ``get_observation_child_inventory``).

The cloud is the in-memory PostgREST double of ``test_sync_key_child_identity``
(``child_row_version=False`` is a server without option B). A mock transport:
these tests prove the client flow, not live server behavior (the isolated
stack's pgTAP and wire checks cover the server).

Design: docs/plans/active/2026-12-17-desktop-sync-executor-redesign.md §11.4 (R1).
"""

from __future__ import annotations

import pytest

from tests.test_sync_key_child_identity import (
    ChildCloud,
    _image,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync
from utils.cloud_sync_impl.pull_only import PullOnlyCloudClient


def _linked(tmp_path, cloud):
    obs_id = _observation()
    _image(obs_id, tmp_path, image_type="field", name="p.jpg")
    assert _push(cloud.client())["errors"] == []
    return obs_id, int(_row("observations", obs_id)["cloud_id"])


# ── The inventory reader ──────────────────────────────────────────────────


def test_the_inventory_is_the_observation_and_every_child_row_with_its_version(two_desktops, tmp_path):
    cloud = ChildCloud()
    obs_id, cloud_id = _linked(tmp_path, cloud)
    [photo] = cloud.rows("observation_images")
    cloud.edit_elsewhere("observation_images", photo["id"], deleted_at="2026-12-20T10:00:00+00:00")

    inventory = cloud.client().get_observation_child_inventory(cloud_id)

    assert inventory["complete"] is True
    assert inventory["observation"]["id"] == cloud_id
    [image] = inventory["images"]
    assert image["id"] == photo["id"] and image["row_version"] == 2, "tombstones included, versioned"
    assert inventory["measurements"] == []
    [request] = [r for r in cloud.requests if r["path"] == "rpc/get_observation_child_inventory"]
    assert request["payload"] == {"p_observation_id": cloud_id}


def test_an_observation_that_is_not_the_callers_is_none_never_an_empty_inventory(two_desktops, tmp_path):
    cloud = ChildCloud()
    _obs_id, cloud_id = _linked(tmp_path, cloud)
    assert cloud.client("someone-else").get_observation_child_inventory(cloud_id) is None
    assert cloud.client().get_observation_child_inventory(cloud_id + 999) is None


def test_a_foreign_child_or_an_oversized_observation_is_an_incomplete_read(two_desktops, tmp_path):
    cloud = ChildCloud()
    _obs_id, cloud_id = _linked(tmp_path, cloud)
    cloud.inventory_limits = (0, 20000)
    oversized = cloud.client().get_observation_child_inventory(cloud_id)
    assert oversized == {"observation": oversized["observation"], "complete": False, "reason": "too_large"}

    cloud.inventory_limits = (2000, 20000)
    cloud.tables["observation_images"][0]["user_id"] = "someone-else"
    foreign = cloud.client().get_observation_child_inventory(cloud_id)
    assert foreign["complete"] is False and foreign["reason"] == "foreign_child"
    assert "images" not in foreign and "measurements" not in foreign


def test_the_inventory_rpc_is_a_read_after_an_upload_refusal_and_in_download_from_cloud(two_desktops, tmp_path):
    cloud = ChildCloud()
    _obs_id, cloud_id = _linked(tmp_path, cloud)
    client = cloud.client()
    client._upload_refusal = "sporely_upgrade_required"
    assert client.get_observation_child_inventory(cloud_id)["complete"] is True

    pull_only = PullOnlyCloudClient(cloud.client())
    assert pull_only.get_observation_child_inventory(cloud_id)["complete"] is True
    assert pull_only._rpc("get_observation_child_inventory", {"p_observation_id": cloud_id}) is not None
    assert pull_only.child_versions_ready() is True
    assert pull_only.write_attempts == []


# ── The capability check ──────────────────────────────────────────────────


def test_the_capability_check_is_one_cached_probe(two_desktops):
    cloud = ChildCloud()
    client = cloud.client()
    assert client.child_versions_ready() is True
    assert client.child_versions_ready() is True
    probes = [r for r in cloud.requests if r["path"] == "rpc/get_observation_child_inventory"]
    assert len(probes) == 1 and probes[0]["payload"] == {"p_observation_id": 0}


def test_a_server_without_option_b_is_not_ready(two_desktops):
    cloud = ChildCloud()
    cloud.child_row_version = False
    assert cloud.client().child_versions_ready() is False


def test_any_other_probe_failure_raises(two_desktops, monkeypatch):
    cloud = ChildCloud()
    client = cloud.client()

    def fail(*_args, **_kwargs):
        raise cloud_sync.CloudSyncError("RPC get_observation_child_inventory: 503 upstream")

    monkeypatch.setattr(client, "_rpc", fail)
    with pytest.raises(cloud_sync.CloudSyncError, match="503"):
        client.child_versions_ready()

