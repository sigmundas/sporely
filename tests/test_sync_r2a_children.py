"""R2a: child rows reconciled one row at a time (redesign §11.4).

Photo removals: the record the local deletion writes (``image_tombstones``)
is sent as a child operation of its live parent observation, a PATCH of
``deleted_at`` pinned to the row's ``row_version`` and its parent, settled
from its record (R1 review item 2, S4b 2.3). The real client, SQLite and
the versioned PostgREST double.
"""
from __future__ import annotations

import pytest

from database import observation_sync_state as state
from database.models import ImageDB, list_pending_image_tombstones
from database.schema import get_connection
from tests.test_sync_key_child_identity import _push, _row, two_desktops  # noqa: F401  (fixture)
from tests.test_sync_s4_child_ops import (
    VersionedCloud,
    _child_op,
    _linked_photo,
    _photo_patches,
)
from utils import cloud_sync
from tests.sync_state_helpers import send_queued_removals  # noqa: E402


def _remove_locally(image_id):
    ImageDB.delete_image(image_id)
    assert list_pending_image_tombstones(), "the local deletion queues the removal"


def _review(obs_id, units):
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, units, reasons=["test"])
        conn.commit()
    finally:
        conn.close()


def test_a_removal_is_one_patch_pinned_to_the_version_and_the_parent(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    version = row["row_version"]
    _remove_locally(image_id)
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    [patch] = _photo_patches(cloud)
    assert set(patch["payload"]) == {"deleted_at"}
    assert ("row_version", f"eq.{version}") in patch["params"]
    assert ("observation_id", f"eq.{_row('observations', obs_id)['cloud_id']}") in patch["params"]
    assert cloud.rows("observation_images")[0]["deleted_at"]
    assert list_pending_image_tombstones() == []
    assert _child_op("photo", f"photo:{row['id']}") is None, "acknowledged from its record"


def test_a_lost_answer_of_a_landed_removal_is_acknowledged_without_a_resend(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    cloud.lose_next_patch_answer = True
    result = _push(cloud.client())
    assert any("got no answer" in error for error in result["errors"]), \
        "an unanswered removal stops only its observation's removals (challenge item 14)"
    assert _child_op("photo", f"photo:{row['id']}") is not None
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    assert _photo_patches(cloud) == [], "a landed removal is never sent again"
    assert _child_op("photo", f"photo:{row['id']}") is None
    assert list_pending_image_tombstones() == []


@pytest.mark.parametrize("unit", ["photo", "images", "*"])
def test_a_removal_waits_for_the_photos_review(two_desktops, tmp_path, unit):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    _review(obs_id, [f"photo:{row['id']}" if unit == "photo" else unit])
    cloud.requests.clear()

    result = _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert any("held" in str(message) for message in result.get("warnings") or result["errors"])
    assert len(list_pending_image_tombstones()) == 1, "it stays queued"
    assert not cloud.rows("observation_images")[0]["deleted_at"]


def test_a_photo_moved_to_another_observation_is_not_this_removals(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    cloud.edit_elsewhere("observation_images", row["id"], observation_id=987654)
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert not cloud.rows("observation_images")[0]["deleted_at"]
    conn = get_connection()
    try:
        assert conn.execute("SELECT COUNT(*) FROM image_tombstones").fetchone()[0] == 0, \
            "the entry goes, so its new observation imports it (challenge item 10)"
    finally:
        conn.close()


def test_a_review_left_on_the_old_parent_of_a_moved_photo_ends_with_its_removal(two_desktops, tmp_path):
    """Round-2 item 10: a removal whose answer was lost was reviewed on its
    old observation, then the web moved the photo; the removal and that
    review end together (no dialog could show the photo there)."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    _review(obs_id, [state.photo_unit(row["id"])])
    cloud.edit_elsewhere("observation_images", row["id"], observation_id=987654)

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert state.photo_unit(row["id"]) not in _review_units(obs_id)
    assert list_pending_image_tombstones() == []
    conn = get_connection()
    try:
        assert not conn.execute("SELECT 1 FROM child_sync_baselines WHERE kind = 'photo' AND cloud_id = ? "
                                "AND observation_id = ?", (str(row["id"]), obs_id)).fetchone(), \
            "nor its baseline here (challenge item 11)"
    finally:
        conn.close()


def _review_units(obs_id):
    conn = get_connection()
    try:
        return set(state.review_ids(conn.cursor(), obs_id))
    finally:
        conn.close()


def test_a_photo_already_removed_in_the_cloud_gets_no_write(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at="2026-12-20T10:00:00+00:00")
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    assert _photo_patches(cloud) == [], "never a no-op write"
    assert list_pending_image_tombstones() == []


def test_a_web_edit_between_the_read_and_the_removal_is_reviewed(two_desktops, tmp_path, monkeypatch):
    from utils.cloud_sync_impl import reconcile_child

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    real_read = reconcile_child._read_row
    edited = []

    def read_then_web_edit(client, kind, cloud_id):
        current = real_read(client, kind, cloud_id)
        if not edited:
            edited.append(True)
            cloud.edit_elsewhere("observation_images", row["id"], notes="web caption")
        return current

    monkeypatch.setattr(reconcile_child, "_read_row", read_then_web_edit)
    cloud.requests.clear()

    _push(cloud.client())

    assert not cloud.rows("observation_images")[0]["deleted_at"], "the pinned version refused it"
    assert f"photo:{row['id']}" in state.review_ids(get_connection().cursor(), obs_id)
    assert len(list_pending_image_tombstones()) == 1


def _queue(cloud_id, *, local_observation_id, observation_cloud_id):
    conn = get_connection()
    try:
        conn.execute("INSERT INTO image_tombstones (deleted_cloud_id, deleted_at, deleted_observation_cloud_id, "
                     "local_observation_id, local_image_id) VALUES (?, ?, ?, ?, NULL)",
                     (str(cloud_id), "2026-12-20T10:00:00+00:00", observation_cloud_id, local_observation_id))
        conn.commit()
    finally:
        conn.close()


def test_a_removal_queued_under_a_stale_local_parent_finds_it_by_its_cloud_id(two_desktops, tmp_path):
    """(Was D3 r7_10 and r10_3.) The parent is the row linked to the cloud
    observation it was queued under; that row's review holds it."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _queue(row["id"], local_observation_id=999, observation_cloud_id=str(_row("observations", obs_id)["cloud_id"]))
    _review(obs_id, ["images"])
    cloud.requests.clear()

    warnings = send_queued_removals(cloud.client())

    assert _photo_patches(cloud) == [] and warnings
    conn = get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_reviews WHERE observation_id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    assert send_queued_removals(cloud.client()) == []
    assert cloud.rows("observation_images")[0]["deleted_at"]


def test_a_removal_whose_observation_is_not_linked_here_waits(two_desktops, tmp_path):
    """(Was D3 r6_7.) No live linked parent: nothing authorizes it, and no
    push visits it (removals are their observation's own work)."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _queue(row["id"], local_observation_id=None, observation_cloud_id=str(_row("observations", obs_id)["cloud_id"]))
    conn = get_connection()
    try:
        conn.execute("UPDATE observations SET cloud_id = NULL WHERE id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    cloud.requests.clear()

    warnings = send_queued_removals(cloud.client())

    assert _photo_patches(cloud) == []
    assert len(list_pending_image_tombstones()) == 1
    assert warnings == []


# ── "Keep only on this device" (R4 rounds 1 and 2, mapped to R2a) ───────────


def test_rows_kept_only_on_this_device_are_never_uploaded_by_the_ordinary_push(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import _create_full, _image, _measurement

    cloud = VersionedCloud()
    obs_id, microscope_id, _m = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    photos, measurements = len(cloud.rows("observation_images")), len(cloud.rows("spore_measurements"))
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    new_photo = _image(obs_id, tmp_path, image_type="field", name="kept.jpg")
    new_measurement = _measurement(microscope_id, length=11.0)
    _review(obs_id, ["images", "measurements"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    specs = cloud_sync.choice_specs(detail)
    kept = [spec for spec in specs if spec["kind"] in {"image", "measurement"} and spec.get("side") == "local_only"]
    assert {(spec["kind"], spec["local_id"]) for spec in kept} == {("image", new_photo),
                                                                 ("measurement", new_measurement)}
    plan = {"baseline": detail["plan_baseline"],
            "items": [{**spec, "choice": "keep_local"} for spec in kept]}
    cloud_sync.apply_resolution(obs_id, plan)
    cloud.requests.clear()
    cloud.media_requests.clear()
    prepared = []
    from tests import test_sync_key_child_identity as child_identity

    real_prepare = child_identity._prepare_all

    def recording_prepare(observation, progress_cb=None):
        items, cleanup, warnings = real_prepare(observation, progress_cb)
        prepared.extend(int(item["image_row"]["id"]) for item in items)
        return items, cleanup, warnings

    child_identity._prepare_all = recording_prepare
    try:
        _push(cloud.client())
        _push(cloud.client())
    finally:
        child_identity._prepare_all = real_prepare

    assert len(cloud.rows("observation_images")) == photos, "the kept photo gets no cloud row"
    assert len(cloud.rows("spore_measurements")) == measurements, "the kept measurement is not created"
    assert [m for m in cloud.media_requests if m[0] == "PUT"] == [], "no bytes uploaded"
    assert new_photo not in prepared, "never prepared"
    from utils.cloud_sync_impl.pending_images import _pending_cloud_pushable_image_ids
    assert new_photo not in _pending_cloud_pushable_image_ids(obs_id), "not pending: no re-dirty loop"


def test_a_kept_row_is_refused_at_its_create_authorization(two_desktops, tmp_path, monkeypatch):
    """Challenge item 12: the keep-only choice is read again in the create's
    authorization transaction (a resolution applied while a push ran)."""
    from tests.test_sync_key_child_identity import _create_full, _measurement
    from utils.cloud_sync_impl import child_reconcile

    cloud = VersionedCloud()
    obs_id, microscope_id, _m = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    count = len(cloud.rows("spore_measurements"))
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    kept = _measurement(microscope_id, length=11.0)
    _review(obs_id, ["measurements"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    [spec] = [s for s in cloud_sync.choice_specs(detail) if s["kind"] == "measurement"]
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_local"}]})
    # The push's early filter read before the Apply (stale): nothing kept.
    monkeypatch.setattr(child_reconcile, "_kept_measurement_ids", lambda _ctx: set())

    _push(cloud.client())

    assert len(cloud.rows("spore_measurements")) == count, f"measurement {kept} not created"


def test_an_upload_chosen_later_withdraws_the_keep_choice(two_desktops, tmp_path):
    """Challenge item 15."""
    from tests.test_sync_key_child_identity import _create_full, _measurement

    cloud = VersionedCloud()
    obs_id, microscope_id, _m = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    kept = _measurement(microscope_id, length=11.0)
    for choice in ("keep_local", "upload"):
        _review(obs_id, ["measurements"])
        detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
        [spec] = [s for s in cloud_sync.choice_specs(detail) if s["kind"] == "measurement"]
        cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                             "items": [{**spec, "choice": choice}]})
        assert (kept in cloud_sync.kept_only_on_this_device()[1]) is (choice == "keep_local")


def test_a_failed_local_read_keeps_the_keep_choice(two_desktops, tmp_path, monkeypatch):
    """Challenge item 14: a transient read failure is no evidence that a
    kept row is gone; the baseline is not rewritten without it."""
    from tests.test_sync_key_child_identity import _create_full, _measurement
    from utils.cloud_sync_impl import baseline

    cloud = VersionedCloud()
    obs_id, microscope_id, _m = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    kept = _measurement(microscope_id, length=11.0)
    _review(obs_id, ["measurements"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    [spec] = [s for s in cloud_sync.choice_specs(detail) if s["kind"] == "measurement"]
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_local"}]})
    assert kept in _kept_measurements(obs_cloud_id)

    def locked():
        raise RuntimeError("database is locked")

    real = baseline.get_connection
    calls = {"n": 0}

    def flaky():
        # The baseline load reads first; the keep-only pruning read fails.
        calls["n"] += 1
        return real() if calls["n"] == 1 else locked()

    with monkeypatch.context() as patch:
        patch.setattr(baseline, "get_connection", flaky)
        with pytest.raises(RuntimeError):
            cloud_sync._store_remote_snapshot(cloud.client(), obs_cloud_id, cloud.rows("observations")[0])
    assert kept in _kept_measurements(obs_cloud_id)


def _kept_measurements(obs_cloud_id):
    import json

    document = json.loads(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id) or "{}")
    return {entry.get("local_id") for entry in
            (document.get("accepted_asymmetry") or {}).get("local_only_measurements") or []}


# ── The comparison is one coherent read (R4 round 1 item 13, mapped to R2a) ──


def test_the_comparison_is_one_inventory_read_never_separate_reads(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _row_ = _linked_photo(tmp_path, cloud)
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.requests.clear()

    cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)

    assert [r["path"] for r in cloud.requests] == ["rpc/get_observation_child_inventory"]


@pytest.mark.parametrize("reason", ["too_large", "foreign_child"])
def test_a_refused_inventory_refuses_the_comparison_with_its_status(two_desktops, tmp_path, reason):
    cloud = VersionedCloud()
    obs_id, _image_id, _row_ = _linked_photo(tmp_path, cloud)
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    if reason == "too_large":
        cloud.inventory_limits = (0, 20000)
    else:
        cloud.tables["observation_images"][0]["user_id"] = "someone-else"
    cloud.requests.clear()

    with pytest.raises(cloud_sync.ChildInventoryRefusedError) as refused:
        cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)

    assert refused.value.reason == reason and "not synced" in str(refused.value)
    assert [r["path"] for r in cloud.requests] == ["rpc/get_observation_child_inventory"], \
        "no fallback to separate reads"


# ── Codex challenge of R2a part 1: photo removals ───────────────────────────


def _lose_removal_answer(cloud, image_id):
    _remove_locally(image_id)
    cloud.drop_next_patch = True
    assert any("got no answer" in error for error in _push(cloud.client())["errors"])


def test_a_cancelled_removal_is_never_sent_again(two_desktops, tmp_path):
    """Item 5: the user rechecks the photo after a lost removal request: no
    delivery of it is authorized any more."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _lose_removal_answer(cloud, image_id)
    ImageDB.clear_image_tombstone_by_deleted_cloud_id(str(row["id"]))
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert not cloud.rows("observation_images")[0]["deleted_at"]


def test_a_removal_landing_after_its_cancellation_is_reviewed(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    cloud.lose_next_patch_answer = True
    assert any("got no answer" in error for error in _push(cloud.client())["errors"])
    ImageDB.clear_image_tombstone_by_deleted_cloud_id(str(row["id"]))

    _push(cloud.client())

    assert f"photo:{row['id']}" in state.review_ids(get_connection().cursor(), obs_id)


def test_the_acknowledgement_completes_the_queued_removal(two_desktops, tmp_path, monkeypatch):
    """Item 6: the queue entry is completed in the acknowledging commit, so a
    failure after it cannot leave it to be sent again over a later restore."""
    from database import models

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)

    def fail(*_a, **_k):
        raise RuntimeError("database is locked")

    with monkeypatch.context() as patch:
        patch.setattr(models, "mark_image_tombstone_synced", fail)
        _push(cloud.client())
    assert list_pending_image_tombstones() == []
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at=None)   # restored elsewhere
    cloud.requests.clear()

    _push(cloud.client())
    assert _photo_patches(cloud) == [] and not cloud.rows("observation_images")[0]["deleted_at"]


def test_observing_another_devices_removal_never_sends_one(two_desktops, tmp_path):
    """Item 7: a removal recorded from the cloud is no local intent: a later
    restore elsewhere is not removed again."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at="2026-12-20T10:00:00+00:00")
    cloud_sync._record_remote_image_tombstones([cloud.rows("observation_images")[0]], local_observation_id=obs_id,
                                               cloud_observation_id=str(_row("observations", obs_id)["cloud_id"]))
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at=None)
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []


def test_another_accounts_client_sends_and_ends_no_removal(two_desktops, tmp_path):
    """Item 8: a client of another account reads nothing of this database's
    photos, which is no evidence: the queue stays."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    from database.schema import update_app_settings

    update_app_settings({"linked_cloud_user_id": cloud.client().user_id})   # where the binding check keeps it

    warnings = send_queued_removals(cloud.client("someone-else"))

    assert warnings and len(list_pending_image_tombstones()) == 1


def test_a_removal_over_a_newer_cloud_edit_is_reviewed(two_desktops, tmp_path):
    """Item 9: the cloud changed the photo after this desktop last
    acknowledged it, then the user removed it here: both sides changed it."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.edit_elsewhere("observation_images", row["id"], notes="web caption")
    _remove_locally(image_id)
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert f"photo:{row['id']}" in state.review_ids(get_connection().cursor(), obs_id)
    assert len(list_pending_image_tombstones()) == 1


def test_keeping_a_cloud_photo_cancels_this_devices_queued_removal(two_desktops, tmp_path):
    """Challenge item 4: the user removed the photo here, the removal was
    reviewed (a web edit), and the user then keeps the cloud photo: the
    queued removal is cancelled in the Apply, never sent afterwards."""
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", row["id"], notes="web caption")
    _remove_locally(image_id)
    _push(cloud.client())
    assert len(list_pending_image_tombstones()) == 1
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    specs = [s for s in cloud_sync.choice_specs(detail) if s["kind"] == "image" and s.get("side") == "cloud_only"]
    assert specs, "the surviving cloud photo is offered"
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_cloud"} for spec in specs]})
    assert list_pending_image_tombstones() == []
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == [] and not cloud.rows("observation_images")[0]["deleted_at"]



# ── Codex challenge round 2 of R2a part 1 ───────────────────────────────────


def test_a_retained_microscope_anchor_keeps_its_protection(two_desktops, tmp_path, monkeypatch):
    """Round 2 item 8: "delete cloud copy" keeps the local image (its queued
    record names none); the anchor protection resolves it by cloud id."""
    from utils.cloud_sync_impl import image_policy

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    ImageDB.queue_image_tombstones_for_local_images([image_id])
    monkeypatch.setattr(image_policy, "microscope_image_requires_public_spore_anchor",
                        lambda local_id: int(local_id) == int(image_id))
    cloud.requests.clear()

    send_queued_removals(cloud.client())

    assert _photo_patches(cloud) == [] and list_pending_image_tombstones() == []


def test_a_removal_landing_after_its_cancellation_on_an_answered_request_is_reviewed(
        two_desktops, tmp_path, monkeypatch):
    """Round 2 item 6: the user rechecks the photo while its removal awaits
    its answer; the answer arrives: the photo is reviewed."""
    from utils.cloud_sync_impl import reconcile_child

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    real_send = reconcile_child._send

    def cancel_while_in_flight(client, op, cloud_id):
        answer = real_send(client, op, cloud_id)
        ImageDB.clear_image_tombstone_by_deleted_cloud_id(str(row["id"]))
        return answer

    monkeypatch.setattr(reconcile_child, "_send", cancel_while_in_flight)
    send_queued_removals(cloud.client())

    assert f"photo:{row['id']}" in state.review_ids(get_connection().cursor(), obs_id)


def test_a_pull_keeps_the_baseline_a_queued_removal_was_decided_against(two_desktops, tmp_path):
    """Round 2 item 4: Download from Cloud before the push must not take the
    web edit into the baseline of a photo removed here."""
    from tests.test_cloud_sync_interleavings import _pull

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _remove_locally(image_id)
    cloud.edit_elsewhere("observation_images", row["id"], notes="web caption")
    _pull(cloud.client(), full=True)
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == [] and not cloud.rows("observation_images")[0]["deleted_at"]
    assert f"photo:{row['id']}" in state.review_ids(get_connection().cursor(), obs_id)
