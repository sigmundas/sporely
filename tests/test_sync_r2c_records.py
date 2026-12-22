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
