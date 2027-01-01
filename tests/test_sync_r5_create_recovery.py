"""R5: a child create whose answer was lost, an app restart, then a local edit
(R2a part 2 round 1 item 12). The operation record holds what was sent, so
the edit is a one-sided change, never an adoption conflict. In-memory cloud
double."""

from __future__ import annotations

import pytest

from database.models import ImageDB, ObservationDB
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _error,
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r3_jobs import _execute
from tests.test_sync_s4_child_ops import VersionedCloud, _reviews
from tests.test_sync_s4b_measurements import _edit_measurement
from utils import cloud_sync

TABLES = {"observation_images": "images", "spore_measurements": "spore_measurements"}


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a, **_k: None)


def _lost_create(tmp_path, table):
    """The INSERT landed; neither its answer nor the lookup after it did."""
    cloud = VersionedCloud()
    obs_id = _observation()
    if table == "observation_images":
        local_id = _image(obs_id, tmp_path, image_type="field", name="p.jpg")
    else:
        local_id = _measurement(_image(obs_id, tmp_path, image_type="microscope", name="m.jpg"))
    cloud.timeout_after_next_insert.add(table)
    cloud.fail_get = lambda name, _filters: (
        _error(503, "", "unavailable") if name == table and cloud.tables[table] else None)
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    cloud.fail_get = None
    [row] = cloud.rows(table)
    assert not str(_row(TABLES[table], local_id)["cloud_id"] or "")
    return cloud, obs_id, local_id, row


def _edit(table, local_id):
    if table == "observation_images":
        ImageDB.update_image(local_id, notes="edited after the restart")
    else:
        _edit_measurement(local_id, length_um=21.0)


@pytest.mark.parametrize("table", list(TABLES))
def test_a_local_edit_after_a_lost_create_is_sent_without_a_review(two_desktops, tmp_path, table):
    cloud, obs_id, local_id, row = _lost_create(tmp_path, table)
    _edit(table, local_id)

    first = _push(cloud.client())
    second = _push(cloud.client())
    _pull(cloud.client())

    assert first["errors"] == [] and second["errors"] == [] and _reviews(obs_id) == {}
    [now] = cloud.rows(table)
    assert str(_row(TABLES[table], local_id)["cloud_id"]) == str(row["id"]) == str(now["id"])
    assert now["notes"] == "edited after the restart" if table == "observation_images" else now["length_um"] == 21.0
    if table == "observation_images":
        assert now["storage_path"] in cloud.objects, "its bytes follow"


@pytest.mark.parametrize("table", list(TABLES))
def test_an_edit_on_both_sides_after_a_lost_create_is_reviewed(two_desktops, tmp_path, table):
    cloud, obs_id, local_id, row = _lost_create(tmp_path, table)
    _edit(table, local_id)
    stored = next(r for r in cloud.tables[table] if r["id"] == row["id"])
    stored.update({"notes": "web"} if table == "observation_images" else {"length_um": 30.0})
    stored["row_version"] += 1
    _push(cloud.client())
    assert _reviews(obs_id), "both values are shown"
    values = _row(TABLES[table], local_id)
    assert values["notes"] == "edited after the restart" if table == "observation_images" \
        else values["length_um"] == 21.0


@pytest.mark.parametrize("choice", ["keep_local", "keep_cloud"])
@pytest.mark.parametrize("table", list(TABLES))
def test_a_lost_link_without_a_record_is_always_resolved_by_the_dialog(two_desktops, tmp_path, table, choice):
    """No record (an older build's crash): the keyed copy that differs is an
    adoption conflict, and each choice of the dialog ends it."""
    from utils.cloud_sync_impl.resolution import apply_resolution, preset_plan

    cloud, obs_id, local_id, row = _lost_create(tmp_path, table)
    _execute("DELETE FROM observation_sync_child_ops")
    _edit(table, local_id)
    assert _push(cloud.client())["errors"]
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
    assert detail["has_manual_conflicts"]
    apply_resolution(obs_id, preset_plan(detail, choice))
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
        _pull(cloud.client())
    assert _reviews(obs_id) == {} and len(cloud.rows(table)) == 1
    assert str(_row(TABLES[table], local_id)["cloud_id"]) == str(row["id"])


# ── What the cloud did to the row before the create was settled ──────────────

def _web(cloud, row, **values):
    stored = next(r for r in cloud.tables["observation_images"] if r["id"] == row["id"])
    stored.update(values)
    stored["row_version"] += 1
    return stored


def _replaced(row) -> str:
    return f"{row['storage_path'].rpartition('/')[0]}/replaced.webp"


def _uploads(cloud) -> list[str]:
    return [key for method, key in cloud.media_requests if method == "PUT"]


@pytest.mark.parametrize("lost, edited", [(True, False), (True, True), (False, True)])
def test_a_photo_removed_on_the_web_is_no_conflict(two_desktops, tmp_path, lost, edited):
    """After a lost create as for any photo: the removal is recorded, the
    photo here is kept, nothing is sent again and no review stays open."""
    cloud, obs_id, local_id, row = _lost_create(tmp_path, "observation_images")
    if not lost:
        assert _push(cloud.client())["errors"] == []
    if edited:
        _edit("observation_images", local_id)
    stored = _web(cloud, row, deleted_at="2026-12-22T00:00:00+00:00")
    cloud.media_requests.clear()
    for _ in range(2):
        assert _push(cloud.client())["errors"] == [] and _reviews(obs_id) == {}
        _pull(cloud.client())
    assert stored["deleted_at"] and len(cloud.tables["observation_images"]) == 1 and _uploads(cloud) == []
    assert _row("images", local_id)["filepath"]


def test_a_measured_microscope_photo_removed_on_the_web_never_blocks_a_later_edit(two_desktops, tmp_path):
    """Its anchor row is not ensured again: nothing fails, nothing is sent
    for it and the observation settles (the wire check, 2026-12-22)."""
    cloud, obs_id = VersionedCloud(), _observation()
    image_id = _image(obs_id, tmp_path, image_type="microscope", name="m.jpg")
    _measurement(image_id)
    assert _push(cloud.client())["errors"] == []
    [row] = cloud.rows("observation_images")
    stored = _web(cloud, row, deleted_at="2026-12-22T00:00:00+00:00")
    ObservationDB.update_observation(obs_id, notes="edited after the web removal")
    cloud.media_requests.clear()
    for _ in range(2):
        assert _push(cloud.client())["errors"] == [] and _reviews(obs_id) == {}
        assert _row("observations", obs_id)["sync_status"] == "synced"
        _pull(cloud.client())
    assert stored["deleted_at"] and len(cloud.tables["observation_images"]) == 1 and _uploads(cloud) == []
    assert _row("images", image_id)["filepath"] and str(_row("images", image_id)["cloud_id"]) == str(row["id"])


@pytest.mark.parametrize("change", [{"sort_order": 4}, {"notes": "web"}])
def test_a_web_change_after_a_lost_create_is_an_ordinary_cloud_change(two_desktops, tmp_path, change):
    cloud, obs_id, local_id, row = _lost_create(tmp_path, "observation_images")
    stored = _web(cloud, row, **change)
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
        _pull(cloud.client())
    [field] = change
    assert stored[field] == change[field] == _row("images", local_id)[field] and _reviews(obs_id) == {}
    assert stored["storage_path"] in cloud.objects, "its bytes follow"


def test_the_same_note_on_both_sides_never_sends_the_old_file_over_a_replaced_one(two_desktops, tmp_path):
    cloud, obs_id, local_id, row = _lost_create(tmp_path, "observation_images")
    _web(cloud, row, storage_path=_replaced(row), notes="B")
    ImageDB.update_image(local_id, notes="B")
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
    assert _uploads(cloud) == [] and _reviews(obs_id) == {}


def test_a_file_unreadable_at_the_recovery_is_never_sent_over_a_replaced_one(two_desktops, tmp_path):
    from pathlib import Path

    cloud, _obs_id, local_id, row = _lost_create(tmp_path, "observation_images")
    _web(cloud, row, storage_path=_replaced(row))
    path = Path(_row("images", local_id)["filepath"])
    away = path.rename(path.with_suffix(".away"))
    _push(cloud.client(), images=False)
    assert _row("images", local_id)["cloud_id"]
    away.rename(path)
    ImageDB.update_image(local_id, notes="edited later")
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
    assert _uploads(cloud) == [] and cloud.rows("observation_images")[0]["notes"] == "edited later"
    # A new file of the user's is sent as always.
    path.write_bytes(path.read_bytes() + b"new")
    ImageDB.update_image(local_id, notes="edited again")
    _push(cloud.client())
    assert _replaced(row) in _uploads(cloud)


def test_a_later_edit_of_a_recovered_photo_with_another_file_is_sent(two_desktops, tmp_path):
    cloud, _obs_id, local_id, row = _lost_create(tmp_path, "observation_images")
    _web(cloud, row, storage_path=_replaced(row))
    assert _push(cloud.client())["errors"] == []
    ImageDB.update_image(local_id, notes="edited later")
    assert _push(cloud.client())["errors"] == []
    assert cloud.rows("observation_images")[0]["notes"] == "edited later" and _uploads(cloud) == []


@pytest.mark.parametrize("choice", ["keep_local", "keep_cloud"])
@pytest.mark.parametrize("table", list(TABLES))
def test_an_earlier_upload_of_the_row_is_reviewed_even_when_nothing_changed_since(
        two_desktops, tmp_path, table, choice):
    """A restored backup, edited before the create that lost its answer: the
    cloud holds the earlier upload (another storage key), the record the
    edited values. The edit is never overwritten unseen."""
    from utils.cloud_sync_impl.resolution import apply_resolution, preset_plan

    cloud, obs_id, local_id, row = _lost_create(tmp_path, table)
    field, earlier = ("notes", "earlier") if table == "observation_images" else ("length_um", 5.0)
    stored = next(r for r in cloud.tables[table] if r["id"] == row["id"])
    stored[field] = earlier
    if table == "observation_images":
        stored["storage_path"] = _replaced(row)
    mine = _row(TABLES[table], local_id)[field]
    _push(cloud.client())
    _pull(cloud.client())
    assert _reviews(obs_id) and _row(TABLES[table], local_id)[field] == mine and stored[field] == earlier
    apply_resolution(obs_id, preset_plan(cloud_sync.get_conflict_detail(cloud.client(), obs_id), choice))
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
        _pull(cloud.client())
    assert _reviews(obs_id) == {}
    kept = mine if choice == "keep_local" else earlier
    assert (_row(TABLES[table], local_id)[field] or None) == (stored[field] or None) == (kept or None)
