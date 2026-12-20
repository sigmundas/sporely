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
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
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

    warnings = cloud_sync.push_photo_tombstones(cloud.client())

    assert _photo_patches(cloud) == [] and warnings
    conn = get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_reviews WHERE observation_id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    assert cloud_sync.push_photo_tombstones(cloud.client()) == []
    assert cloud.rows("observation_images")[0]["deleted_at"]


def test_a_removal_whose_observation_is_not_linked_here_waits(two_desktops, tmp_path):
    """(Was D3 r6_7.) No live linked parent: nothing authorizes it."""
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

    warnings = cloud_sync.push_photo_tombstones(cloud.client())

    assert _photo_patches(cloud) == []
    assert len(list_pending_image_tombstones()) == 1
    assert warnings and all("held" in w for w in warnings)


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

    _push(cloud.client())
    _push(cloud.client())

    assert len(cloud.rows("observation_images")) == photos, "the kept photo gets no cloud row"
    assert len(cloud.rows("spore_measurements")) == measurements, "the kept measurement is not created"
    assert not cloud.media_requests or all(new_photo != m for m in cloud.media_requests)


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
