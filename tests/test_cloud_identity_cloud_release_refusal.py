"""A desktop resolution the cloud's taxonomy release refuses never loops dirty.

2026-12-13: after PR #105, a Download from Cloud (full pull) still marked 34
observations dirty with ``local_only_fields=['taxon_identity']``, and the next
Sync now pushed them as no-ops. The desktop had resolved each cloud row's
NorTaxa tuple to a Sporely ID, but the cloud's scoped active release lacks
every one of those IDs: ``set_observation_identification_v2`` refuses them
(``22023``), and ``_preserve_identity_missing_from_cloud_release`` finds the
tuple already in the cloud and writes nothing. Two picker picks the cloud
also lacks looped the same way. The push now records each refusal
(``utils/cloud_sync_impl/identity_refusals.py``), and change detection treats
that exact local/cloud pair as settled.

The real client, ``push_all``, ``pull_all``, ``sync_all`` and SQLite run
against the shared fake cloud of ``test_sync_key_child_identity``; the fake's
identity RPC applies the server's release-membership guard.
"""
from __future__ import annotations

import copy

import pytest

from database import models
from utils import cloud_sync
from utils.cloud_sync_impl import conflict_detail, identity_state, preflight, push_payloads
from utils.taxon_identity import TaxonIdentity
from tests.test_sync_key_child_identity import ChildCloud, _observation, _row, _set
from tests.test_sync_key_observation_identity import (
    USER_ID,
    _FakeResponse,
    _error,
    _now,
    two_desktops,  # noqa: F401  (fixture)
)

#: NorTaxa 52330 (Panaeolina foenisecii), resolved by the desktop release to a
#: concept the scoped cloud release does not hold.
_TUPLE = ("nortaxa", "nortaxa_taxon_id", "52330")
_DESKTOP_ONLY_ID = 624659
_IN_CLOUD_RELEASE_ID = 40673
_IDENTITY_COLUMNS = (
    "selected_sporely_taxon_id",
    "taxon_identity_state",
    "taxon_identity_source_system",
    "taxon_identity_namespace",
    "taxon_identity_external_id",
    "taxon_identity_raw_external_id",
)
_IDENTITY_RPCS = {
    "rpc/set_observation_identification_v2",
    "rpc/set_observation_selected_taxon_v2",
}


class ScopedReleaseCloud(ChildCloud):
    """The identity RPCs with the server's guards: the caller owns the row,
    and a Sporely ID must be in the active release."""

    def __init__(self, release: set[int]):
        super().__init__()
        self.release = set(release)
        # D3: save_observation applies the same release decision (D0 §4.2).
        self.saves.release_taxa = self.release

    def handle(self, method, url, *, headers, payload):
        path = next((p for p in _IDENTITY_RPCS if f"/rest/v1/{p}" in url), None)
        if path is None:
            response = super().handle(method, url, headers=headers, payload=payload)
            # The server's identity columns exist on every row (NULL by default).
            for row in self.tables["observations"]:
                for column in _IDENTITY_COLUMNS:
                    row.setdefault(column, None)
            return response
        body = dict(payload or {})
        self.requests.append({"method": method.upper(), "table": "rpc", "path": path,
                              "params": [], "headers": dict(headers), "payload": copy.deepcopy(body)})
        taxon_id = body.get("p_sporely_taxon_id")
        if taxon_id is not None and int(taxon_id) not in self.release:
            return _error(400, "22023",
                          f"sporely_taxon_id {taxon_id} is missing from the active taxonomy-v2 release")
        rows = [r for r in self.tables["observations"]
                if r["id"] == int(body["p_observation_id"]) and r["user_id"] == USER_ID]
        if not rows:
            return _error(403, "42501", "observation not found or caller does not own it")
        if path == "rpc/set_observation_selected_taxon_v2":
            body.update({"p_identity_state": "sporely_v2", "p_source_system": "sporely",
                         "p_namespace": "sporely_taxon_id", "p_external_id": str(taxon_id),
                         "p_raw_external_id": None})
        rows[0].update({
            "selected_sporely_taxon_id": taxon_id,
            "taxon_identity_state": body.get("p_identity_state"),
            "taxon_identity_source_system": body.get("p_source_system"),
            "taxon_identity_namespace": body.get("p_namespace"),
            "taxon_identity_external_id": body.get("p_external_id"),
            "taxon_identity_raw_external_id": body.get("p_raw_external_id"),
            "updated_at": _now(),
        })
        return _FakeResponse(200, None)

    def identity_rpcs(self) -> list[dict]:
        """Identity writes: D3's save_observation identity operations, in
        the old RPCs' argument names for these assertions."""
        found = [r["payload"] for r in self.requests if r["path"] in _IDENTITY_RPCS]
        for request in self.requests:
            identity = (request.get("payload") or {}).get("p_identity") if request["path"] == "rpc/save_observation" else None
            if identity:
                found.append({"p_sporely_taxon_id": identity.get("sporely_taxon_id"), "action": identity["action"],
                              **{f"p_{k}": v for k, v in (identity.get("provider") or {}).items()}})
        return found

    def cloud_writes(self) -> list[dict]:
        return [r for r in self.requests if r["method"] in {"POST", "PATCH", "DELETE"}]


@pytest.fixture
def installed_release_maps_the_tuple(monkeypatch):
    """The desktop release maps NorTaxa 52330 to both IDs used here."""
    def resolves(source, namespace, external_id, sporely_id):
        return (source, namespace, external_id) == _TUPLE and int(sporely_id) in {
            _DESKTOP_ONLY_ID, _IN_CLOUD_RELEASE_ID,
        }

    for module in (cloud_sync, push_payloads, identity_state, conflict_detail, preflight):
        monkeypatch.setattr(module, "_installed_release_resolves_tuple", resolves)
    monkeypatch.setattr(cloud_sync, "_installed_taxon_concept", lambda sid: None)


def _resolved_observation(sporely_id: int) -> int:
    identity = TaxonIdentity.from_prefixed_external_id(
        "NBIC:52330", scientific_name="Panaeolina foenisecii",
    ).resolved_to(sporely_id)
    assert identity.is_proven_sporely
    return _observation(genus="Panaeolina", species="foenisecii", **identity.to_row())


def _push(client) -> dict:
    return cloud_sync.push_all(
        client, sync_images=False, prepare_images_cb=None,
        remote_obs=client.list_remote_observations(), sync_calibrations=False,
        full_pull=False, verify_stamped_measurements=False,
    )


def _download_from_cloud(client) -> list[str]:
    """Settings › Cloud sync › Download from Cloud; the observation errors
    (the fake cloud serves no reference-library feeds)."""
    result = cloud_sync.sync_all(client, sync_images=False, materialize_remote_images=False, pull_only=True)
    return [e for e in result["errors"] if not str(e).startswith("reference pull:")]


def _refusal_record(cloud_id) -> str:
    return str(models.SettingsDB.get_setting(
        f"sporely_cloud_identity_release_refusal_{cloud_id}", "",
    ) or "")


def _status(obs_id: int) -> str:
    return str(_row("observations", obs_id).get("sync_status") or "")


def test_a_resolution_the_cloud_release_refuses_settles_after_one_push(
    two_desktops, installed_release_maps_the_tuple, capsys,
):
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID})
    obs_id = _resolved_observation(_DESKTOP_ONLY_ID)

    # First push: the row is created, the release refuses the desktop's ID,
    # and the tuple is preserved as external_unresolved (the shape the live
    # cloud rows hold).
    assert _push(cloud.client())["errors"] == []
    cloud_row = cloud.rows("observations")[0]
    assert cloud_row["selected_sporely_taxon_id"] is None
    assert cloud_row["taxon_identity_state"] == "external_unresolved"
    assert (cloud_row["taxon_identity_source_system"], cloud_row["taxon_identity_namespace"],
            cloud_row["taxon_identity_external_id"]) == _TUPLE
    # D3: one identity operation with the fallback; the server preserves
    # the tuple in the same call (D0 §4.2 case 2), not a second RPC.
    assert [rpc["p_sporely_taxon_id"] for rpc in cloud.identity_rpcs()] == [_DESKTOP_ONLY_ID]

    # Any cloud change makes the pull compare the row field by field. Before
    # the fix that comparison read the preserved tuple as a pending local
    # identity: the pull left the row dirty without refreshing its snapshot,
    # so every later full pull compared it again (2026-12-13: full pull →
    # dirty, push → no-op, repeat).
    cloud.edit_elsewhere("observations", cloud_row["id"], notes="checked on the web")
    for _ in range(3):
        capsys.readouterr()
        assert _download_from_cloud(cloud.client()) == []
        assert _status(obs_id) != "dirty", capsys.readouterr().out
        writes_before = len(cloud.cloud_writes())
        assert _push(cloud.client())["errors"] == []
        assert _status(obs_id) != "dirty"
    assert _row("observations", obs_id)["notes"] == "checked on the web"

    # The desktop keeps its stronger proof; the cloud keeps the preserved tuple.
    local = TaxonIdentity.from_row(_row("observations", obs_id))
    assert local.is_proven_sporely and local.sporely_taxon_id == _DESKTOP_ONLY_ID
    assert cloud.rows("observations")[0]["taxon_identity_state"] == "external_unresolved"
    assert len(cloud.cloud_writes()) == writes_before


def test_a_dirty_observation_still_upgrades_the_tuple_when_the_cloud_release_has_the_id(
    two_desktops, installed_release_maps_the_tuple,
):
    """Settling the refused case must not stop the upgrade PR #105 enabled:
    any push of the observation still sends the resolution through the RPC."""
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID})
    obs_id = _resolved_observation(_DESKTOP_ONLY_ID)
    assert _push(cloud.client())["errors"] == []
    assert _download_from_cloud(cloud.client()) == []

    # A later desktop release resolves the tuple to a concept the cloud holds,
    # and the observation is edited (dirty) before the next Sync now.
    _set("observations", obs_id, sporely_taxon_id=_IN_CLOUD_RELEASE_ID,
         notes="seen again", sync_status="dirty")

    assert _push(cloud.client())["errors"] == []
    cloud_row = cloud.rows("observations")[0]
    assert cloud_row["selected_sporely_taxon_id"] == _IN_CLOUD_RELEASE_ID
    assert cloud.identity_rpcs()[-1]["p_sporely_taxon_id"] == _IN_CLOUD_RELEASE_ID


def test_a_picker_pick_the_cloud_release_refuses_settles_after_one_push(two_desktops):
    """Obs 1043 shape: a taxon-picker pick the cloud release lacks, against a
    cloud row with no identity. Nothing can be preserved (no provider tuple),
    the row keeps its local pick, and the next full pulls leave it alone."""
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID})
    pick = TaxonIdentity.from_taxonomy_v2_artifact(625621, scientific_name="Mycena sp.", rank="species")
    obs_id = _observation(genus="Mycena", species="sp.", **pick.to_row())

    assert _push(cloud.client())["errors"] == []
    cloud_row = cloud.rows("observations")[0]
    assert cloud_row["selected_sporely_taxon_id"] is None
    # D3: the refused set_sporely, then the reduced save with the name only
    # (the cloud holds no concept, so nothing is cleared, D0 §4.3).
    assert [rpc["p_sporely_taxon_id"] for rpc in cloud.identity_rpcs()] == [625621, None]
    assert (cloud_row["genus"], cloud_row["species"]) == ("Mycena", "sp.")
    # D3: phase 2 is a versioned save against the INSERT's own row, which
    # proves the cloud identity is empty: the refusal is recorded at once.
    assert _refusal_record(cloud_row["id"])

    cloud.edit_elsewhere("observations", cloud_row["id"], notes="checked again")
    for _ in range(2):
        assert _download_from_cloud(cloud.client()) == []
        assert _status(obs_id) != "dirty"
        assert _push(cloud.client())["errors"] == []
    assert TaxonIdentity.from_row(_row("observations", obs_id)).sporely_taxon_id == 625621


def test_a_new_resolution_is_not_hidden_by_an_old_refusal_on_a_synced_row(
    two_desktops, installed_release_maps_the_tuple,
):
    """Codex 2026-12-13: sync_status is no proof that a push ran (the pull's
    media retry stamps rows synced). A refusal record covers only the exact
    identity the cloud refused, so a changed resolution on a row that is not
    dirty still reaches the cloud through the next full pull and push, and
    the accepted RPC removes the record."""
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID})
    obs_id = _resolved_observation(_DESKTOP_ONLY_ID)
    assert _push(cloud.client())["errors"] == []
    cloud_id = cloud.rows("observations")[0]["id"]
    assert _refusal_record(cloud_id)

    _set("observations", obs_id, sporely_taxon_id=_IN_CLOUD_RELEASE_ID, sync_status="synced")
    cloud.edit_elsewhere("observations", cloud_id, notes="checked on the web")
    assert _download_from_cloud(cloud.client()) == []
    assert _status(obs_id) == "dirty"

    assert _push(cloud.client())["errors"] == []
    assert cloud.rows("observations")[0]["selected_sporely_taxon_id"] == _IN_CLOUD_RELEASE_ID
    assert _refusal_record(cloud_id) == ""
    assert _download_from_cloud(cloud.client()) == []
    assert _status(obs_id) != "dirty"


def test_the_push_side_dirty_check_honours_a_refusal_only_while_the_cloud_holds_the_baseline(
    two_desktops, installed_release_maps_the_tuple,
):
    """Codex 2026-12-13: the push-side stale-change check and the pull must
    agree. Without the live cloud row, or once the cloud moved off the
    recorded identity, the refused identity is still a local change."""
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID})
    obs_id = _resolved_observation(_DESKTOP_ONLY_ID)
    assert _push(cloud.client())["errors"] == []
    cloud_row = copy.deepcopy(cloud.rows("observations")[0])
    cloud_id = str(cloud_row["id"])
    local = _row("observations", obs_id)

    assert cloud_sync._local_has_real_changes_since_snapshot(local, cloud_id, remote_obs=cloud_row) is False
    assert cloud_sync._local_has_real_changes_since_snapshot(local, cloud_id) is True
    moved = dict(cloud_row, selected_sporely_taxon_id=_IN_CLOUD_RELEASE_ID, taxon_identity_state="sporely_v2")
    assert cloud_sync._local_has_real_changes_since_snapshot(local, cloud_id, remote_obs=moved) is True


def test_reset_cloud_link_forgets_refusal_records():
    from database import models as db_models

    assert "sporely_cloud_identity_release_refusal_" in db_models._CLOUD_SQLITE_SETTING_PREFIXES


@pytest.mark.parametrize("with_notes", [True, False], ids=["with-a-notes-edit", "identity-only"])
def test_a_push_without_a_proven_local_identity_drops_the_refusal(
    two_desktops, installed_release_maps_the_tuple, with_notes,
):
    """Codex 2026-12-13: a cleared local identity leaves no refusal behind, so
    a later pick of the same ID is a new attempt, not a settled difference.

    D3: driven through the real push. The deleted selected-taxon push used to
    drop the record when the local identity was not proven; the behaviour
    that matters is that the later pick reaches the server again."""
    from utils.taxon_identity import IDENTITY_COLUMNS

    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID})
    obs_id = _resolved_observation(_DESKTOP_ONLY_ID)
    assert _push(cloud.client())["errors"] == []
    cloud_id = cloud.rows("observations")[0]["id"]
    assert _refusal_record(cloud_id)

    # The owner clears the identity (names kept) and syncs.
    cleared = {column: None for column in IDENTITY_COLUMNS}
    # Codex D3-S2 finding 14: also without any other edit (nothing to send).
    notes = {"notes": "cleared"} if with_notes else {}
    _set("observations", obs_id, sporely_taxon_id=None, sync_status="dirty", **notes, **cleared)
    assert _push(cloud.client())["errors"] == []
    assert not _refusal_record(cloud_id)

    # Then picks the same concept again: a new attempt, sent to the server.
    repick = TaxonIdentity.from_prefixed_external_id(
        "NBIC:52330", scientific_name="Panaeolina foenisecii",
    ).resolved_to(_DESKTOP_ONLY_ID)
    _set("observations", obs_id, notes="picked again", sync_status="dirty", **repick.to_row())
    sent_before = len(cloud.identity_rpcs())
    assert _push(cloud.client())["errors"] == []
    assert [rpc["p_sporely_taxon_id"] for rpc in cloud.identity_rpcs()[sent_before:]] == [_DESKTOP_ONLY_ID]
