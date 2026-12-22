"""R2c: per-row records replacing whole-observation ones (redesign §10.5,
owner decision 2026-12-22 B).

The cloud is the shared PostgREST double of ``test_sync_key_child_identity``
(option B). A mock transport: these tests prove the client flow, not live
server behaviour.
"""

from __future__ import annotations

from database import observation_sync_state as state
from database.models import ImageDB
from database.schema import get_connection
from tests.test_sync_key_child_identity import (
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r2a_children import _review
from tests.test_sync_r2a_part2 import _linked_full
from utils import cloud_sync


def _keep_locally(cloud, obs_id: int, obs_cloud_id: str) -> None:
    _review(obs_id, ["images", "measurements"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    specs = [spec for spec in cloud_sync.choice_specs(detail)
             if spec["kind"] in {"image", "measurement"} and spec.get("side") == "local_only"]
    assert specs
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_local"} for spec in specs]})


# ── (a) "Keep only on this device" is the local row's own record ─────────────


def test_the_keep_mark_survives_unlinking_its_source_observation(two_desktops, tmp_path):
    """R2a part 2 round 1 item 1: the mark lived in the source observation's
    baseline, so unlinking that observation after a move dropped it."""
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    target = _observation(genus="Russula", species="emetica")
    assert _push(cloud.client())["errors"] == []
    kept = _image(obs_id, tmp_path, image_type="field", name="kept.jpg")
    kept_measurement = _measurement(kept, length=12.0)
    _keep_locally(cloud, obs_id, obs_cloud_id)
    assert ImageDB.move_images_to_observation([kept], obs_id, target) == 1

    conn = get_connection()
    try:
        state.forget_cloud_binding(conn.cursor(), obs_id, status="dirty")
        conn.commit()
    finally:
        conn.close()

    assert kept in cloud_sync.kept_only_on_this_device()[0]
    assert kept_measurement in cloud_sync.kept_only_on_this_device()[1]
    photos = {str(row["sync_key"]) for row in cloud.rows("observation_images")}
    _push(cloud.client())
    assert str(_row("images", kept)["sync_key"]) not in {
        str(row["sync_key"]) for row in cloud.rows("observation_images")} - photos, "never uploaded"


def test_the_keep_mark_leaves_the_observation_baseline(two_desktops, tmp_path):
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    kept = _image(obs_id, tmp_path, image_type="field", name="kept.jpg")
    _keep_locally(cloud, obs_id, obs_cloud_id)

    import json

    document = json.loads(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id) or "{}")
    asymmetry = document.get("accepted_asymmetry") or {}
    assert not asymmetry.get("local_only_images") and not asymmetry.get("local_only_measurements")
    assert kept in cloud_sync.kept_only_on_this_device()[0]


def test_an_upload_choice_in_the_observation_a_kept_photo_moved_to_ends_the_mark(two_desktops, tmp_path):
    """R2a part 2 round 2 item 10: the mark was stored in the source
    observation's baseline, which an Apply in the target could not change."""
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    target = _observation(genus="Russula", species="emetica")
    assert _push(cloud.client())["errors"] == []
    target_cloud_id = str(_row("observations", target)["cloud_id"])
    kept = _image(obs_id, tmp_path, image_type="field", name="kept.jpg")
    _keep_locally(cloud, obs_id, obs_cloud_id)
    assert ImageDB.move_images_to_observation([kept], obs_id, target) == 1
    ImageDB.update_image(kept, notes="now for the cloud")      # an edit shows the kept row again

    _review(target, ["images"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), target, target_cloud_id)
    [spec] = [spec for spec in cloud_sync.choice_specs(detail)
              if spec["kind"] == "image" and spec.get("side") == "local_only"]
    cloud_sync.apply_resolution(target, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "upload"}]})

    assert kept not in cloud_sync.kept_only_on_this_device()[0]


def test_deleting_the_row_deletes_its_keep_record(two_desktops, tmp_path):
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    kept = _image(obs_id, tmp_path, image_type="field", name="kept.jpg")
    _keep_locally(cloud, obs_id, obs_cloud_id)

    ImageDB.delete_image(kept)

    conn = get_connection()
    try:
        assert conn.execute("SELECT COUNT(*) FROM sync_kept_local_photos").fetchone()[0] == 0
    finally:
        conn.close()


# ── (b) whose intent a queued photo removal carries ─────────────────────────

from tests.test_sync_r2a_part2 import _insert_tombstone, _reviews, _tombstone  # noqa: E402


def _second_photo(cloud, obs_id, tmp_path):
    photo = _image(obs_id, tmp_path, image_type="field", name="second.jpg")
    assert _push(cloud.client())["errors"] == []
    return photo, str(_row("images", photo)["cloud_id"])


def _sql(statement, *params):
    conn = get_connection()
    try:
        conn.execute(statement, params)
        conn.commit()
    finally:
        conn.close()


def _cloud_photo(cloud, cloud_image_id):
    return next(row for row in cloud.rows("observation_images") if str(row["id"]) == cloud_image_id)


def test_new_records_carry_their_writers_intent(two_desktops, tmp_path):
    cloud, obs_id, _image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    photo, cloud_image_id = _second_photo(cloud, obs_id, tmp_path)

    ImageDB.delete_image(photo)

    assert _tombstone(cloud_image_id)["intent"] == "local"


def test_an_older_builds_removal_of_a_moved_fileless_photo_is_sent(two_desktops, tmp_path):
    """Round 2 item 2, first case: the R2a reclassification marked this
    real removal done; with an unknown intent it is sent, because the row
    still equals its acknowledged baseline."""
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    photo, cloud_image_id = _second_photo(cloud, obs_id, tmp_path)
    target = _observation(genus="Russula", species="emetica")
    _sql("UPDATE images SET cloud_id = NULL, observation_id = ? WHERE id = ?", target, photo)
    _insert_tombstone(cloud_image_id, local_observation_id=obs_id, deleted_observation_cloud_id=obs_cloud_id)
    assert _tombstone(cloud_image_id)["intent"] == "unknown"

    _push(cloud.client())

    assert _cloud_photo(cloud, cloud_image_id)["deleted_at"]
    assert _tombstone(cloud_image_id)["delete_synced_at"]


def test_an_older_builds_record_of_a_row_restored_since_is_reviewed_never_sent(two_desktops, tmp_path):
    """Round 2 item 2, second case: an observed removal whose local image
    survived looks like a cloud-copy removal; with no acknowledged row to
    show it is still the user's last word, it is reviewed."""
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    _photo, cloud_image_id = _second_photo(cloud, obs_id, tmp_path)
    _sql("DELETE FROM child_sync_baselines WHERE kind = 'photo' AND cloud_id = ?", cloud_image_id)
    _insert_tombstone(cloud_image_id, local_observation_id=obs_id, deleted_observation_cloud_id=obs_cloud_id)

    _push(cloud.client())

    assert not _cloud_photo(cloud, cloud_image_id)["deleted_at"], "never removed unseen"
    assert f"photo:{cloud_image_id}" in _reviews(obs_id)
    assert _tombstone(cloud_image_id)["delete_synced_at"] is None


def test_an_older_builds_record_of_a_row_already_removed_is_completed_without_a_write(two_desktops, tmp_path):
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    _photo, cloud_image_id = _second_photo(cloud, obs_id, tmp_path)
    cloud.edit_elsewhere("observation_images", int(cloud_image_id), deleted_at="2026-05-02T10:00:00+00:00")
    _insert_tombstone(cloud_image_id, local_observation_id=obs_id, deleted_observation_cloud_id=obs_cloud_id)
    cloud.requests.clear()

    _push(cloud.client())

    assert not cloud.writes("observation_images"), "nothing to remove: never a no-op write"
    assert _tombstone(cloud_image_id)["delete_synced_at"]
