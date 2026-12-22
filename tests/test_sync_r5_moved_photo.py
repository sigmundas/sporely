"""R5 (§11.7 items 11 and 12 (c)): a photo the cloud moved to another
observation while this device holds it in the old one is reviewed under its
new observation, with the choice "Move this device's copy here". Its
``sync_key`` never changes. In-memory cloud double."""

from __future__ import annotations

import pytest

from database import observation_sync_state as state
from database.models import ImageDB, MeasurementDB, ObservationDB
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r3_jobs import _cloud_id, _execute, _mosaics, _tile_ids
from tests.test_sync_r5_decisions import _committed
from tests.test_sync_r5_measurement_deletions import DeletingCloud, _queue
from tests.test_sync_s4_child_ops import _reviews
from utils import cloud_sync
from utils.cloud_sync_impl.resolution import apply_resolution, preset_plan


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a, **_k: None)


def _moved(tmp_path, *, image_type="microscope"):
    """Two synced observations; the web moves the photo of the first to the
    second."""
    cloud = DeletingCloud()
    source = _observation()
    image_id = _image(source, tmp_path, image_type=image_type, name="p.jpg")
    spores = [_measurement(image_id, length=10.0 + n) for n in range(2)] if image_type == "microscope" else []
    target = _observation(genus="Inocybe")
    _image(target, tmp_path, image_type="field", name="t.jpg")
    if spores:
        ObservationDB.update_spore_statistics(source, MeasurementDB.format_spore_statistics(
            MeasurementDB.get_measurements_for_observation(source)))
    assert _push(cloud.client())["errors"] == []
    return cloud, source, target, image_id, spores


def _web_move(cloud, image_id, target, **values):
    cloud_photo = str(_row("images", image_id)["cloud_id"])
    row = next(r for r in cloud.tables["observation_images"] if str(r["id"]) == cloud_photo)
    row.update(observation_id=int(_cloud_id(target)), **values)
    row["row_version"] = int(row.get("row_version") or 1) + 1
    for observation in cloud.tables["observations"]:
        observation["updated_at"] = "2099-01-01T00:00:00+00:00"
    return cloud_photo


def _decide(cloud, obs_id, choice):
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
    assert detail["has_manual_conflicts"]
    if choice in {"keep_local", "keep_cloud", "merge"}:
        plan = preset_plan(detail, choice)
    else:
        plan = {"items": [{**spec, "choice": choice} for spec in cloud_sync.choice_specs(detail)],
                "derived_statistics": "unchanged", "baseline": detail["plan_baseline"]}
    apply_resolution(obs_id, plan)
    return detail


def _settle(cloud):
    for _ in range(2):
        result = _push(cloud.client())
        _pull(cloud.client())
    return result


def test_the_move_is_reviewed_under_the_new_observation_and_never_duplicated(two_desktops, tmp_path):
    cloud, source, target, image_id, _spores = _moved(tmp_path)
    cloud_photo = _web_move(cloud, image_id, target)
    _pull(cloud.client())
    assert f"photo:{cloud_photo}" in _reviews(target) and f"photo:{cloud_photo}" in _reviews(source)
    detail = cloud_sync.get_conflict_detail(cloud.client(), target)
    [pair] = [p for p in detail["image_pairs"] if p.get("held_copy")]
    assert pair["held_copy"]["local_id"] == image_id and pair["held_copy"]["observation_id"] == source
    [spec] = cloud_sync.choice_specs(detail)
    assert spec["held_image_id"] == image_id, "one choice: its measurements follow the photo"
    assert len(ImageDB.get_images_for_observation(target)) == 1


@pytest.mark.parametrize("choice", ["move_here", "keep_cloud", "merge"])
@pytest.mark.parametrize("kept_first", [False, True])
def test_moving_this_devices_copy_settles_both_observations(two_desktops, tmp_path, choice, kept_first):
    cloud, source, target, image_id, spores = _moved(tmp_path)
    key = _row("images", image_id)["sync_key"]
    links = {i: _row("spore_measurements", i)["cloud_id"] for i in spores}
    cloud_photo = _web_move(cloud, image_id, target)
    _pull(cloud.client())
    if kept_first:
        _decide(cloud, source, "keep_local")
        _pull(cloud.client())
        assert not str(_row("images", image_id)["cloud_id"] or "")
    # "keep_cloud" is the preset here: the cloud's side is its move.
    _decide(cloud, target, "keep_cloud" if choice == "keep_cloud" else choice)

    result = _settle(cloud)

    row = _row("images", image_id)
    assert (row["observation_id"], str(row["cloud_id"]), row["sync_key"]) == (target, cloud_photo, key)
    assert {i: _row("spore_measurements", i)["cloud_id"] for i in spores} == links
    assert result["errors"] == [] and _reviews(source) == {} and _reviews(target) == {}
    assert len(cloud.rows("observation_images")) == 2 and len(cloud.rows("spore_measurements")) == 2
    assert _mosaics(cloud, source) == []
    [mosaic] = _mosaics(cloud, target)
    assert _tile_ids(cloud, mosaic) == {str(v) for v in links.values()}
    texts = {str(o["id"]): o.get("spore_statistics") for o in cloud.tables["observations"]}
    assert not texts[_cloud_id(source)] and texts[_cloud_id(target)].endswith("n = 2")
    assert not _committed(state.kept_local_ids, "photo")


@pytest.mark.parametrize("kept_first", [False, True])
def test_keeping_it_only_in_the_cloud_settles_the_review_too(two_desktops, tmp_path, kept_first):
    cloud, source, target, image_id, _spores = _moved(tmp_path)
    _web_move(cloud, image_id, target)
    _pull(cloud.client())
    if kept_first:
        _decide(cloud, source, "keep_local")
    detail = cloud_sync.get_conflict_detail(cloud.client(), target)
    apply_resolution(target, {"items": [{**s, "choice": "keep_cloud"} for s in cloud_sync.choice_specs(detail)],
                              "derived_statistics": "unchanged", "baseline": detail["plan_baseline"]})
    assert _reviews(target) == {}
    if not kept_first:
        _decide(cloud, source, "keep_local")
    assert _settle(cloud)["errors"] == []
    assert _reviews(source) == {} and _reviews(target) == {}
    assert _row("images", image_id)["observation_id"] == source
    assert len(ImageDB.get_images_for_observation(target)) == 1


def test_an_edit_on_each_side_is_kept_and_a_double_edit_is_reviewed(two_desktops, tmp_path):
    cloud, source, target, image_id, _spores = _moved(tmp_path, image_type="field")
    ImageDB.update_image(image_id, notes="desktop note")
    cloud_photo = _web_move(cloud, image_id, target, micro_category="web category")
    _pull(cloud.client())
    _decide(cloud, target, "move_here")
    _push(cloud.client())
    # Its baseline moved along: both sides changed, so the photo's values are reviewed.
    row = next(r for r in cloud.tables["observation_images"] if str(r["id"]) == cloud_photo)
    assert row["micro_category"] == "web category" and _row("images", image_id)["notes"] == "desktop note"
    assert f"photo:{cloud_photo}" in _reviews(target)
    _decide(cloud, target, "keep_cloud")
    assert _settle(cloud)["errors"] == [] and _reviews(target) == {} and _reviews(source) == {}


def test_a_one_sided_edit_needs_no_second_review(two_desktops, tmp_path):
    cloud, source, target, image_id, _spores = _moved(tmp_path, image_type="field")
    cloud_photo = _web_move(cloud, image_id, target, notes="web note")
    _pull(cloud.client())
    _decide(cloud, target, "move_here")
    assert _settle(cloud)["errors"] == []
    assert _row("images", image_id)["notes"] == "web note" and _reviews(target) == {}
    assert not [r for r in cloud.media_requests if r[0] == "PUT" and cloud_photo in r[1]]


def test_a_queued_measurement_deletion_moves_with_its_photo(two_desktops, tmp_path):
    cloud, source, target, image_id, [first, second] = _moved(tmp_path)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    _web_move(cloud, image_id, target)
    _push(cloud.client())
    _pull(cloud.client())
    assert len(_queue()) == 1
    _decide(cloud, target, "move_here")
    # (The push's collective review of the source, left without a difference,
    # is ended by the gate the app runs after a sync.)
    _push(cloud.client())
    assert _reviews(target) == {}
    assert cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": source, "cloud_id": _cloud_id(source)}]) == ([], [])
    assert _settle(cloud)["errors"] == [] and _reviews(source) == {}
    assert _queue() == [] and gone not in {str(r["id"]) for r in cloud.rows("spore_measurements")}
    assert [row["id"] for row in MeasurementDB.get_measurements_for_observation(target)] == [second]


def test_apply_is_refused_when_the_copy_changed_since_the_comparison(two_desktops, tmp_path):
    cloud, _source, target, image_id, _spores = _moved(tmp_path)
    _web_move(cloud, image_id, target)
    _pull(cloud.client())
    detail = cloud_sync.get_conflict_detail(cloud.client(), target)
    ImageDB.update_image(image_id, notes="edited while the dialog was open")
    with pytest.raises(cloud_sync.CloudSyncError):
        apply_resolution(target, preset_plan(detail, "merge"))
    assert _row("images", image_id)["observation_id"] != target
    _decide(cloud, target, "move_here")


def test_an_unlinked_photo_waiting_for_its_own_create_is_no_move(two_desktops, tmp_path):
    cloud, _source, target, image_id, _spores = _moved(tmp_path, image_type="field")
    _execute("UPDATE images SET cloud_id = NULL WHERE id = ?", (image_id,))
    assert cloud_sync.photo_held_in_another_observation(
        _row("images", image_id)["observation_id"], cloud.rows("observation_images")[0]) is None
