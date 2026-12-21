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
    _prepare_all,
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
    cloud.requests.clear()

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



# ── A server without option B: the sync refuses, nothing written ─────────


def _writes(cloud) -> list[dict]:
    return [r for r in cloud.requests if r["method"] in {"POST", "PATCH", "DELETE"}
            and r["path"] != "rpc/get_observation_child_inventory"]


@pytest.mark.parametrize("pull_only", [False, True])
def test_a_sync_with_a_server_without_option_b_refuses_before_any_read_or_write(two_desktops, tmp_path, pull_only):
    cloud = ChildCloud()
    obs_id, _cloud_id = _linked(tmp_path, cloud)
    image_id = _image(obs_id, tmp_path / "later", image_type="field", name="b.jpg")
    cloud.child_row_version = False
    cloud.requests.clear()
    cloud.media_requests.clear()
    before = _row("observations", obs_id)

    with pytest.raises(cloud_sync.CloudChildVersionsMissingError) as refused:
        cloud_sync.sync_all(cloud.client(), sync_images=True, materialize_remote_images=True,
                            full_pull=False, pull_only=pull_only)

    assert str(refused.value) == cloud_sync.CHILD_VERSIONS_MISSING_MESSAGE
    assert _writes(cloud) == [] and cloud.media_requests == []
    assert {(r["method"], r["table"]) for r in cloud.requests} <= {("GET", "observations"), ("POST", "rpc")}, \
        "the account-binding check and the probe only: no child read"
    assert _row("observations", obs_id) == before
    assert _row("images", image_id)["cloud_id"] in (None, "")


def test_the_resolver_and_media_download_refuse_without_option_b(two_desktops, tmp_path):
    cloud = ChildCloud()
    obs_id, _cloud_id = _linked(tmp_path, cloud)
    cloud.child_row_version = False
    cloud.requests.clear()

    with pytest.raises(cloud_sync.CloudChildVersionsMissingError):
        cloud_sync.resolve_conflict(cloud.client(), obs_id, "keep_cloud")
    with pytest.raises(cloud_sync.CloudChildVersionsMissingError):
        cloud_sync.materialize_cloud_media_for_observation(cloud.client(), obs_id)
    with pytest.raises(cloud_sync.CloudChildVersionsMissingError):
        cloud_sync.backfill_public_spore_mosaics(cloud.client())
    assert _writes(cloud) == []


def test_a_sync_with_option_b_runs_after_one_probe(two_desktops, tmp_path):
    cloud = ChildCloud()
    obs_id = _observation()
    _image(obs_id, tmp_path, image_type="field", name="p.jpg")
    client = cloud.client()

    result = cloud_sync.sync_all(client, sync_images=True, prepare_images_cb=_prepare_all,
                                 materialize_remote_images=False, full_pull=False)

    assert [e for e in result["errors"] if "reference" not in str(e)] == []   # (the double has no reference feed)
    probes = [r for r in cloud.requests if r["path"] == "rpc/get_observation_child_inventory"
              and r["payload"] == {"p_observation_id": 0}]
    assert len(probes) == 1, "one capability probe; each observation's child read is its own"
    assert cloud.rows("observation_images"), "the photo row was created"


# ── Lost answers under option B ───────────────────────────────────────────


def _send(cloud, obs_id, image_id, row, body):
    from utils.cloud_sync_impl.sync_commit import AUTOMATIC

    return cloud_sync.send_child_patch(
        cloud.client(), observation_id=obs_id, obs_cloud_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo",
        cloud_id=str(row["id"]), local_id=image_id, body=body, remote_row=row, authority=AUTOMATIC,
        baseline_of=cloud_sync.photo_baseline_of, previous_baseline=None,
    )


def _linked_photo(tmp_path, cloud):
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path, image_type="field", name="p.jpg")
    assert _push(cloud.client())["errors"] == []
    [row] = cloud.rows("observation_images")
    return obs_id, image_id, row


def _settle(cloud, row):
    return cloud_sync.settle_outstanding(cloud.client(), "photo", f"photo:{row['id']}", local_id=None,
                                         baseline_of=cloud_sync.photo_baseline_of)


def _op(row):
    from database import observation_sync_state as state
    from database.schema import get_connection

    conn = get_connection()
    try:
        return state.load_child_op(conn.cursor(), "photo", f"photo:{row['id']}")
    finally:
        conn.close()


def test_a_lost_write_of_unversioned_columns_only_is_uncertain_never_resent(two_desktops, tmp_path):
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.drop_next_patch = True
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        _send(cloud, obs_id, image_id, row, {"storage_exif_safe": not row.get("storage_exif_safe")})
    cloud.requests.clear()

    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        _settle(cloud, row)

    assert held.value.reason == "uncertain"
    assert _op(row)["state"] == "uncertain"
    assert cloud.writes("observation_images") == [], "the version proves nothing about it: never resent"


def test_a_lost_restore_is_proven_undelivered_by_the_version_and_sent_again(two_desktops, tmp_path):
    # deleted_at is versioned by D6 though it is no content field.
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at="2026-12-20T10:00:00+00:00")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    cloud.drop_next_patch = True
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        cloud_sync.restore_photo_row(cloud.client(), obs_id, obs_cloud_id, str(row["id"]))
    cloud.requests.clear()

    restored = _settle(cloud, row)

    [patch] = cloud.writes("observation_images", "PATCH")
    assert patch["payload"] == {"deleted_at": None}
    assert restored["deleted_at"] is None and _op(row) is None


def test_a_write_whose_storage_key_moved_is_reviewed_never_sent_onto_the_new_key(two_desktops, tmp_path):
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.edit_elsewhere("observation_images", row["id"], storage_path="u/replaced-by-another-writer.webp")
    assert cloud.rows("observation_images")[0]["row_version"] == row["row_version"], "a key is unversioned"
    cloud.requests.clear()

    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        _send(cloud, obs_id, image_id, row, {"storage_exif_safe": not row.get("storage_exif_safe")})

    assert held.value.reason == "review"
    assert len(cloud.writes("observation_images", "PATCH")) == 1, "one delivery, pinned to the key it read"
    assert cloud.rows("observation_images")[0]["storage_exif_safe"] == row.get("storage_exif_safe")
    assert _op(row) is None


# ── The operation record persists its account (S4a round 3) ──────────────


def test_an_operation_record_keeps_its_account_and_only_that_account_settles_it(two_desktops, tmp_path):
    from tests.test_sync_key_observation_identity import OTHER_USER_ID
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.drop_next_patch = True
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        _send(cloud, obs_id, image_id, row, {"notes": "desktop note"})
    record = _op(row)
    assert record["account"] == cloud.client().user_id
    cloud.requests.clear()

    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        cloud_sync.settle_outstanding(cloud.client(OTHER_USER_ID), "photo", f"photo:{row['id']}", local_id=None,
                                      baseline_of=cloud_sync.photo_baseline_of)

    assert held.value.reason == "account"
    assert cloud.requests == [], "another account neither reads nor sends it"
    assert _op(row)["state"] == "sending", "kept for its own account"
    assert _settle(cloud, row)["notes"] == "desktop note", "its own account delivers it again"


# ── Codex R1 review ───────────────────────────────────────────────────────


def test_upload_facts_whose_object_was_replaced_are_never_acknowledged_by_a_matching_flag(two_desktops, tmp_path):
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    flag = not row.get("storage_exif_safe")
    # The Worker replaced the object, with the same flag this write sends.
    cloud.edit_elsewhere("observation_images", row["id"], storage_path="u/replacement.webp", storage_exif_safe=flag)

    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        _send(cloud, obs_id, image_id, row, {"storage_exif_safe": flag})

    assert held.value.reason == "review", "the flag describes another object than the one it was written for"
    assert _op(row) is None


def test_another_writers_version_bump_keeps_an_unversioned_write_uncertain(two_desktops, tmp_path):
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.drop_next_patch = True
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        _send(cloud, obs_id, image_id, row, {"storage_exif_safe": not row.get("storage_exif_safe")})
    cloud.edit_elsewhere("observation_images", row["id"], metadata_purpose="owner_sync")   # versioned
    assert cloud.rows("observation_images")[0]["row_version"] != row["row_version"]

    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        _settle(cloud, row)

    assert held.value.reason == "uncertain" and _op(row)["state"] == "uncertain"


def test_a_restore_another_desktop_made_first_is_acknowledged_not_reviewed(two_desktops, tmp_path):
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at="2026-12-20T10:00:00+00:00")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]

    def restored_elsewhere(table, _filters):
        cloud.after_get = None
        cloud.edit_elsewhere("observation_images", row["id"], deleted_at=None)

    cloud.after_get = restored_elsewhere

    restored = cloud_sync.restore_photo_row(cloud.client(), obs_id, obs_cloud_id, str(row["id"]))

    assert restored["deleted_at"] is None and _op(row) is None


# ── An unanswered write may still land (R0 challenge, in-flight PATCH) ──────


def _lost_note_under_review(tmp_path, cloud):
    from database import observation_sync_state as state
    from database.schema import get_connection

    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.drop_next_patch = True
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        _send(cloud, obs_id, image_id, row, {"notes": "desktop note"})
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, [f"photo:{row['id']}"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    cloud.requests.clear()
    return obs_id, image_id, row


def _age_the_delivery(row, minutes):
    from datetime import datetime, timedelta, timezone

    from database.schema import get_connection

    conn = get_connection()
    try:
        conn.execute("UPDATE observation_sync_child_ops SET sent_at = ? WHERE unit_key = ?",
                     ((datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat(), f"photo:{row['id']}"))
        conn.commit()
    finally:
        conn.close()


def test_an_unmoved_version_does_not_end_a_write_that_may_still_land(two_desktops, tmp_path):
    """The reread shows the old values at the pinned version, and the row is
    under review (no resend): the record stays and the row is held, so a
    delivery landing after the read is acknowledged, never left unseen."""
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _lost_note_under_review(tmp_path, cloud)

    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        _settle(cloud, row)
    assert held.value.reason == "in_flight"
    assert _op(row) is not None, "the record stays while a delivery may still commit"
    assert cloud.writes("observation_images") == []

    # The lost request commits late.
    cloud.edit_elsewhere("observation_images", row["id"], notes="desktop note")
    settled = _settle(cloud, row)
    assert settled["notes"] == "desktop note" and _op(row) is None


def test_past_the_in_flight_bound_an_unmoved_version_proves_it_never_landed(two_desktops, tmp_path):
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _lost_note_under_review(tmp_path, cloud)
    _age_the_delivery(row, minutes=16)

    current = _settle(cloud, row)
    assert current is not None and current["notes"] != "desktop note"
    assert _op(row) is None, "no delivery can commit any more: abandoned, decided afresh"
    assert cloud.writes("observation_images") == []


def test_a_refused_resend_keeps_the_earlier_unanswered_delivery_outstanding(two_desktops, tmp_path, monkeypatch):
    """R2a challenge item 1: delivery 1 lost its answer; delivery 2 gets a
    definite refusal. Delivery 1 can still commit: the record stays."""
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.drop_next_patch = True
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        _send(cloud, obs_id, image_id, row, {"notes": "desktop note"})
    client = cloud.client()

    def refuse(*_a, **_k):
        raise cloud_sync.CloudWriteRejectedError("permission denied")

    monkeypatch.setattr(client, "_patch", refuse)
    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        cloud_sync.settle_outstanding(client, "photo", f"photo:{row['id']}", local_id=None,
                                      baseline_of=cloud_sync.photo_baseline_of)
    assert held.value.reason == "in_flight"
    assert _op(row) is not None and _op(row)["delivery"] == 2


def test_only_a_read_started_after_the_bound_ends_an_unanswered_write(two_desktops, tmp_path, monkeypatch):
    """R2a challenge item 2: the read that shows the old values was started
    before the bound passed (its answer arrived after it): no proof."""
    from datetime import datetime, timedelta, timezone

    from tests.test_sync_s4_child_ops import VersionedCloud
    from utils.cloud_sync_impl import reconcile_child

    cloud = VersionedCloud()
    obs_id, image_id, row = _lost_note_under_review(tmp_path, cloud)
    _age_the_delivery(row, minutes=14)
    real_read = reconcile_child._read_row

    def slow_read(client, kind, cloud_id):
        answer = real_read(client, kind, cloud_id)
        _age_the_delivery(row, minutes=16)      # the answer arrives after the bound
        return answer

    monkeypatch.setattr(reconcile_child, "_read_row", slow_read)
    with pytest.raises(cloud_sync.ChildOpHeld) as held:
        _settle(cloud, row)
    assert held.value.reason == "in_flight" and _op(row) is not None


def test_the_in_flight_bound_starts_when_the_request_is_handed_over(two_desktops, tmp_path, monkeypatch):
    """R2a challenge item 3: ``sent_at`` is stamped as the request is handed
    to the transport, not at the authorization (a desktop suspended in
    between must not start the bound early)."""
    from datetime import datetime, timezone

    from database import observation_sync_state as state
    from tests.test_sync_s4_child_ops import VersionedCloud

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.drop_next_patch = True
    monkeypatch.setattr(state, "_now", lambda: "2000-01-01T00:00:00+00:00")   # the authorization's clock
    before = datetime.now(timezone.utc)
    with pytest.raises(cloud_sync.WriteNoAnswerError):
        _send(cloud, obs_id, image_id, row, {"notes": "desktop note"})
    assert datetime.fromisoformat(_op(row)["sent_at"]) >= before
