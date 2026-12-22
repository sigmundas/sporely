"""R5: a child create whose answer was lost, an app restart, then a local edit
(R2a part 2 round 1 item 12). The operation record holds what was sent, so
the edit is a one-sided change, never an adoption conflict. In-memory cloud
double."""

from __future__ import annotations

import pytest

from database.models import ImageDB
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
