"""R5 (owner decision 2026-12-23 C): a measurement the user deletes here is
deleted in the cloud, through its own queue (``measurement_tombstones``,
redesign §10.6).

The cloud is the in-memory PostgREST and Worker double of
``test_sync_key_child_identity``: these tests prove the client's flow, not
live server behaviour.
"""

from __future__ import annotations

import gc
import sqlite3

import pytest
import requests

from database import observation_sync_state as state
from database.models import ImageDB, MeasurementDB, ObservationDB, reset_cloud_sync_state
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _SUMMARIES,
    _error,
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r3_jobs import _execute, _measured, _mosaics, _owed, _tile_ids
from tests.test_sync_s4_child_ops import VersionedCloud, _reviews
from utils import cloud_sync


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a, **_k: None)


class DeletingCloud(VersionedCloud):
    """Loses the answer of a DELETE that landed (``lose_next_delete_answer``)
    or never arrived (``drop_next_delete``)."""

    lose_next_delete_answer = False
    drop_next_delete = False

    def handle(self, method, url, **kwargs):
        measurement = method.upper() == "DELETE" and "/spore_measurements" in url
        if measurement and self.drop_next_delete:
            self.drop_next_delete = False
            raise requests.ConnectionError("reset before the request was read")
        response = super().handle(method, url, **kwargs)
        if measurement and self.lose_next_delete_answer:
            self.lose_next_delete_answer = False
            raise requests.Timeout("read timed out after the DELETE landed")
        return response


def _queue() -> list[dict]:
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute("SELECT * FROM measurement_tombstones ORDER BY id")]
    finally:
        conn.close()


def _cloud_measurements(cloud) -> dict[str, dict]:
    return {str(row["id"]): row for row in cloud.tables["spore_measurements"]}


def _local_measurements(obs_id) -> list[int]:
    return [int(row["id"]) for row in MeasurementDB.get_measurements_for_observation(obs_id)]


def _deletes(cloud) -> list[dict]:
    return cloud.writes("spore_measurements", "DELETE")


def _web_edit(cloud, cloud_id, **values):
    """Another client changes the cloud row (its version moves)."""
    row = _cloud_measurements(cloud)[str(cloud_id)]
    row.update(values)
    row["row_version"] = int(row.get("row_version") or 1) + 1
    for observation in cloud.tables["observations"]:
        observation["updated_at"] = "2099-01-01T00:00:00+00:00"


def test_a_deleted_measurement_is_deleted_in_the_cloud_with_its_mosaic_and_summary(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, second] = _measured(tmp_path, cloud)
    gone, kept = (str(_row("spore_measurements", i)["cloud_id"]) for i in (first, second))
    parent = str(_cloud_measurements(cloud)[gone]["image_id"])
    version = _cloud_measurements(cloud)[gone]["row_version"]
    [old] = [dict(m) for m in _mosaics(cloud, obs_id)]

    MeasurementDB.delete_measurement(first)
    [entry] = _queue()
    assert (entry["deleted_cloud_id"], entry["deleted_image_cloud_id"], entry["intent"]) == (gone, parent, "local")
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []

    [request] = _deletes(cloud)
    assert {("id", f"eq.{gone}"), ("row_version", f"eq.{version}"), ("image_id", f"eq.{parent}")} <= set(
        map(tuple, request["params"]))
    assert set(_cloud_measurements(cloud)) == {kept} and _queue() == []
    [mosaic] = _mosaics(cloud, obs_id)
    assert _tile_ids(cloud, mosaic) == {kept} and old["storage_key"] not in cloud.objects
    assert [r["n_spores"] for r in cloud.derived[_SUMMARIES]] == [1]
    conn = get_connection()
    try:
        assert state.child_baseline_row(conn.cursor(), obs_id, "measurement", gone) is None
    finally:
        conn.close()
    _pull(cloud.client())
    assert _local_measurements(obs_id) == [second]


def test_a_quiet_sync_sends_the_deletion(two_desktops, tmp_path):
    cloud = DeletingCloud()
    _obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    _push(cloud.client(), images=False)
    assert len(_deletes(cloud)) == 1 and _queue() == []


def test_a_pull_before_the_send_does_not_bring_it_back(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, second] = _measured(tmp_path, cloud)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    _web_edit(cloud, _row("spore_measurements", second)["cloud_id"], length_um=33.0)
    _execute("UPDATE observations SET synced_at = NULL WHERE id = ?", (obs_id,))
    _pull(cloud.client())
    assert _local_measurements(obs_id) == [second]
    assert gone in _cloud_measurements(cloud) and len(_queue()) == 1
    assert _push(cloud.client())["errors"] == []
    assert gone not in _cloud_measurements(cloud) and _queue() == []


# ── What queues nothing ──────────────────────────────────────────────────────

def test_only_the_users_own_deletion_queues_one(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, image_id, [first, second] = _measured(tmp_path, cloud)
    # A missing local row (a lost row, or a deletion made before the queue existed).
    _execute("DELETE FROM spore_measurements WHERE id = ?", (first,))
    # Re-measuring edits the row in place.
    MeasurementDB.rescale_image_measurements(image_id, 0.1, 0.2)
    MeasurementDB.scale_measurement_points(image_id, 0.5)
    assert _queue() == []
    _push(cloud.client())
    assert _deletes(cloud) == [] and len(_cloud_measurements(cloud)) == 2

    # A removal observed in the cloud is reviewed, never repeated as ours.
    cloud.tables["spore_measurements"] = [
        r for r in cloud.tables["spore_measurements"] if str(r["id"]) != str(_row("spore_measurements", second)["cloud_id"])]
    _execute("UPDATE observations SET synced_at = NULL WHERE id = ?", (obs_id,))
    _pull(cloud.client())
    assert _queue() == [] and _deletes(cloud) == []


def test_an_unlinked_or_kept_measurement_queues_nothing(two_desktops, tmp_path):
    cloud = DeletingCloud()
    unlinked_obs = _observation()
    unlinked = _measurement(_image(unlinked_obs, tmp_path, image_type="microscope", name="u.jpg"))
    MeasurementDB.delete_measurement(unlinked)

    _obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    kept = _measurement(image_id, length=30.0)
    conn = get_connection()
    try:
        state.record_kept_local(conn.cursor(), "measurement", kept, {"choice": "keep_local"})
        conn.commit()
    finally:
        conn.close()
    MeasurementDB.delete_measurement(kept)
    assert _queue() == []


@pytest.mark.parametrize("how", ["photo", "observation", "move", "republish"])
def test_a_local_cascade_queues_no_measurement_deletion(two_desktops, tmp_path, how):
    cloud = DeletingCloud()
    obs_id, image_id, [first, second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    [queued] = _queue()
    if how == "photo":
        ImageDB.delete_image(image_id)
    elif how == "observation":
        ObservationDB.delete_observation(obs_id)
    elif how == "move":
        other = _observation(genus="Inocybe")
        assert ImageDB.move_images_to_observation([image_id], obs_id, other) == 1
    else:
        ImageDB.clear_image_cloud_sync_state(image_id)
    # Only the deletion the user made of a measurement itself is queued; it
    # goes with its observation.
    assert _queue() == ([] if how == "observation" else [queued])
    if how == "photo":
        _push(cloud.client())
        assert cloud.tables["observation_images"][0]["deleted_at"], "the photo's own removal hides the rest"
        assert queued["deleted_cloud_id"] not in _cloud_measurements(cloud)
        assert len(_deletes(cloud)) == 1


def test_setting_the_scale_bar_again_deletes_the_old_bar(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    old = MeasurementDB.replace_calibration_measurement(image_id, ((0, 0), (10, 0)), 5.0)
    assert _push(cloud.client())["errors"] == []
    old_cloud = str(_row("spore_measurements", old)["cloud_id"])
    new = MeasurementDB.replace_calibration_measurement(image_id, ((0, 0), (20, 0)), 10.0)
    assert [entry["deleted_cloud_id"] for entry in _queue()] == [old_cloud]
    assert _push(cloud.client())["errors"] == []
    assert old_cloud not in _cloud_measurements(cloud)
    assert str(_row("spore_measurements", new)["cloud_id"]) in _cloud_measurements(cloud)
    _pull(cloud.client())
    assert len(_local_measurements(obs_id)) == 3


@pytest.mark.parametrize("how", ["unlink", "reset"])
def test_an_unlink_or_an_account_reset_sends_nothing(two_desktops, tmp_path, how):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    if how == "reset":
        reset_cloud_sync_state()
    else:
        conn = get_connection()
        try:
            state.forget_cloud_binding(conn.cursor(), obs_id, status="dirty")
            conn.commit()
        finally:
            conn.close()
    assert _queue() == []


def test_a_restored_backup_sends_no_queued_deletion(two_desktops, tmp_path):
    from utils.archive.full_backup import create_full_backup
    from utils.archive.full_restore import restore_full_backup

    cloud = DeletingCloud()
    _obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    archive = tmp_path / "queued.sporely"
    create_full_backup(archive, app_version="test", qsettings_values={})
    gc.collect()
    restore_full_backup(archive, app_version="test", safety_backup_path=tmp_path / "safety.sporely",
                        close_live=lambda: None, reopen_live=lambda: None)
    gc.collect()
    assert _queue() == []


# ── The send ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("landed", [True, False])
def test_a_lost_answer_is_settled_from_the_record(two_desktops, tmp_path, landed):
    cloud = DeletingCloud()
    _obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    cloud.lose_next_delete_answer, cloud.drop_next_delete = landed, not landed
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    assert len(_queue()) == 1
    assert _push(cloud.client())["errors"] == []
    assert gone not in _cloud_measurements(cloud) and _queue() == []
    assert len(_deletes(cloud)) == 1                # (the double records only what reached it)


def test_a_lost_deletion_the_cloud_changed_meanwhile_is_reviewed(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    cloud.drop_next_delete = True
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    _web_edit(cloud, gone, length_um=44.0)
    _push(cloud.client())
    assert gone in _cloud_measurements(cloud) and f"measurement:{gone}" in _reviews(obs_id)


@pytest.mark.parametrize("hold", ["review", "privacy"])
def test_the_deletion_waits_for_a_review_and_a_narrowing(two_desktops, tmp_path, hold, monkeypatch):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    if hold == "review":
        conn = get_connection()
        try:
            state.record_review(conn.cursor(), obs_id, [f"measurement:{gone}"], reasons=["test"])
            conn.commit()
        finally:
            conn.close()
    else:
        from utils.cloud_sync_impl import child_writer
        monkeypatch.setattr(child_writer, "privacy_hold", lambda *_a: "a narrowing")
    result = _push(cloud.client())
    assert result["errors"] and _deletes(cloud) == [] and len(_queue()) == 1


def test_a_deletion_made_before_the_create_was_answered_reaches_the_cloud(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    new = _measurement(image_id, length=30.0)
    cloud.timeout_after_next_insert.add("spore_measurements")
    cloud.fail_get = lambda table, _filters: (
        _error(503, "", "unavailable") if table == "spore_measurements" and len(cloud.tables[table]) == 3 else None)
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    cloud.fail_get = None
    assert len(_cloud_measurements(cloud)) == 3 and _row("spore_measurements", new)["cloud_id"] is None
    MeasurementDB.delete_measurement(new)
    [entry] = _queue()
    assert entry["deleted_cloud_id"] is None and entry["sync_key"]
    _push(cloud.client())
    _pull(cloud.client())
    assert len(_cloud_measurements(cloud)) == 2 and len(_local_measurements(obs_id)) == 2 and _queue() == []


def test_a_never_uploaded_measurement_ends_its_entry_without_a_write(two_desktops, tmp_path):
    cloud = DeletingCloud()
    _obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(_measurement(image_id, length=30.0))
    assert _push(cloud.client())["errors"] == []
    assert _queue() == [] and _deletes(cloud) == []


def test_a_widening_waits_for_a_held_deletion(two_desktops, tmp_path):
    from tests.test_cloud_sync_interleavings import _desktop_edit

    cloud = DeletingCloud()
    obs_id, _second, gone = _changed_after_deletion(tmp_path, cloud, sharing_scope="private")
    _desktop_edit(obs_id, sharing_scope="public")
    _push(cloud.client())
    [observation] = cloud.tables["observations"]
    assert observation["visibility"] == "private"
    _decide(cloud, obs_id, "choice:delete_cloud")
    for _ in range(2):
        _push(cloud.client())
    assert observation["visibility"] == "public" and gone not in _cloud_measurements(cloud)


# ── The review ───────────────────────────────────────────────────────────────

def _changed_after_deletion(tmp_path, cloud, **values):
    obs_id, _image_id, [first, second] = _measured(tmp_path, cloud, **values)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    _web_edit(cloud, gone, length_um=44.0)
    result = _push(cloud.client())
    assert result["errors"] and _deletes(cloud) == [] and f"measurement:{gone}" in _reviews(obs_id)
    return obs_id, second, gone


def _decide(cloud, obs_id, preset_or_choice):
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
    assert detail["has_manual_conflicts"]
    if preset_or_choice in {"keep_local", "keep_cloud", "merge"}:
        from utils.cloud_sync_impl.resolution import preset_plan
        plan = preset_plan(detail, preset_or_choice)
    else:
        [spec] = cloud_sync.choice_specs(detail)
        assert spec["deleted_here"]
        plan = {"items": [{**spec, "choice": preset_or_choice.removeprefix("choice:")}],
                "derived_statistics": "unchanged", "baseline": detail["plan_baseline"]}
    from utils.cloud_sync_impl.resolution import apply_resolution
    apply_resolution(obs_id, plan)


@pytest.mark.parametrize("choice, in_cloud, here", [
    ("choice:delete_cloud", False, False), ("keep_local", False, False),
    ("choice:download", True, True), ("keep_cloud", True, True), ("merge", True, True),
    ("choice:keep_cloud", True, False),
])
def test_every_choice_settles_the_review_of_a_changed_measurement(two_desktops, tmp_path, choice, in_cloud, here):
    cloud = DeletingCloud()
    obs_id, second, gone = _changed_after_deletion(tmp_path, cloud)
    _decide(cloud, obs_id, choice)
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
        _pull(cloud.client())
    assert _reviews(obs_id) == {} and _queue() == []
    assert (gone in _cloud_measurements(cloud)) is in_cloud
    local = MeasurementDB.get_measurements_for_observation(obs_id)
    assert (gone in {str(row["cloud_id"]) for row in local}) is here
    assert _owed(obs_id) == set()


def test_a_reviewed_deletion_ends_when_the_cloud_row_goes_too(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _second, gone = _changed_after_deletion(tmp_path, cloud)
    cloud.tables["spore_measurements"] = [r for r in cloud.tables["spore_measurements"] if str(r["id"]) != gone]
    assert _push(cloud.client())["errors"] == []
    assert _reviews(obs_id) == {} and _queue() == []


def test_a_queued_deletion_is_no_choice_of_an_unrelated_comparison(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
    assert not detail["has_manual_conflicts"]
    assert [d["action"] for d in detail["automatic_decisions"]["media"]] == ["delete_automatic"]


def test_the_queue_refuses_what_it_must(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    good = (obs_id, "c1", "k1", "p1", "local", "now")
    sql = ("INSERT INTO measurement_tombstones (observation_id, deleted_cloud_id, sync_key, deleted_image_cloud_id, "
           "intent, deleted_at) VALUES (?, ?, ?, ?, ?, ?)")
    _execute(sql, good)
    for bad in [(999999, "c2", None, "p", "local", "n"), (obs_id, None, None, "p", "local", "n"),
                (obs_id, "c2", None, "p", "observed", "n"), (obs_id, "c1", None, "p", "local", "n")]:
        with pytest.raises(sqlite3.IntegrityError):
            _execute(sql, bad)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        state.ensure_observation_sync_state_schema(cursor)
        state.ensure_observation_sync_state_schema(cursor)
        conn.commit()
    finally:
        conn.close()
    assert len(_queue()) == 1
