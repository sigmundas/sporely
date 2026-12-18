"""S4b of the desktop sync executor redesign: one decision per linked spore
measurement and its version-conditional write under an operation record.

The cloud is the in-memory PostgREST double of ``test_sync_key_child_identity``
with the D6 version half (option B) on both child tables
(``test_sync_s4_child_ops.VersionedCloud``). A mock transport: these tests
prove the client flow, not live server behavior.

Design: docs/plans/active/2026-12-17-desktop-sync-executor-redesign.md §2, §3.3, §6.
"""

from __future__ import annotations

import pytest
import requests

from database import observation_sync_state as state
from database.models import MeasurementDB
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_s4_child_ops import VersionedCloud
from utils import cloud_sync
from utils.cloud_sync_impl import sync_writer


class MeasurementCloud(VersionedCloud):
    """Loses the answer of the next measurement PATCH after it landed."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.lose_next_measurement_answer = False

    def _get(self, table, params, filters):
        response = super()._get(table, params, filters)
        if table == "spore_measurements" and not self.child_row_version:
            # The cloud's measurement rows have no updated_at (option A'
            # leaves them unversioned).
            rows = [{k: v for k, v in row.items() if k != "updated_at"} for row in response.json() or []]
            response = type(response)(response.status_code, rows, response.headers)
        return response

    def _patch(self, table, filters, payload, headers, **kw):
        matched = bool(self._match(table, filters))
        response = super()._patch(table, filters, payload, headers, **kw)
        if table == "spore_measurements" and self.lose_next_measurement_answer and matched:
            self.lose_next_measurement_answer = False
            raise requests.Timeout("read timed out after the PATCH landed")
        return response


def _linked_measurement(tmp_path, cloud):
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path, image_type="microscope", name="m.jpg")
    measurement_id = _measurement(image_id)
    assert _push(cloud.client())["errors"] == []
    [row] = cloud.rows("spore_measurements")
    return obs_id, image_id, measurement_id, row


def _edit_measurement(measurement_id, **values):
    """A user edit of a measurement: the row changes and its observation is
    dirty (what the measurement tools do)."""
    conn = get_connection()
    try:
        conn.execute(
            f"UPDATE spore_measurements SET {', '.join(f'{k} = ?' for k in values)} WHERE id = ?",
            [*values.values(), measurement_id],
        )
        observation_id = conn.execute(
            "SELECT i.observation_id FROM spore_measurements m JOIN images i ON i.id = m.image_id WHERE m.id = ?",
            (measurement_id,),
        ).fetchone()[0]
        conn.commit()
    finally:
        conn.close()
    cloud_sync.mark_observation_dirty(observation_id)


def _measurement_patches(cloud):
    return cloud.writes("spore_measurements", "PATCH")


def _reviews(obs_id) -> dict:
    conn = get_connection()
    try:
        return state.review_ids(conn.cursor(), obs_id)
    finally:
        conn.close()


def _child_op(unit):
    conn = get_connection()
    try:
        return state.load_child_op(conn.cursor(), "measurement", unit)
    finally:
        conn.close()


def _pending_jobs(obs_id):
    conn = get_connection()
    try:
        return state.pending_jobs(conn.cursor(), obs_id)
    finally:
        conn.close()


def test_a_local_edit_is_one_version_conditional_patch_of_the_changed_fields(two_desktops, tmp_path, monkeypatch):
    cloud = MeasurementCloud()
    monkeypatch.setattr(cloud_sync, "run_jobs", lambda *a, **k: {})   # the owed jobs stay visible
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    version = row["row_version"]
    _edit_measurement(measurement_id, length_um=12.5)
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    [patch] = _measurement_patches(cloud)
    assert ("row_version", f"eq.{version}") in patch["params"]
    assert ("image_id", f"eq.{row['image_id']}") in patch["params"]
    assert patch["payload"] == {"length_um": 12.5}
    assert cloud.rows("spore_measurements")[0]["length_um"] == 12.5
    assert _child_op(f"measurement:{row['id']}") is None
    assert {"mosaic", "spore_summary"} <= set(_pending_jobs(obs_id)), "its jobs are owed"


def test_a_cloud_only_edit_is_never_overwritten_and_the_pull_applies_it(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    cloud.edit_elsewhere("spore_measurements", row["id"], length_um=20.0)
    cloud.requests.clear()

    _push(cloud.client())
    assert _measurement_patches(cloud) == []
    _pull(cloud.client())

    assert _row("spore_measurements", measurement_id)["length_um"] == 20.0
    assert not any(unit.startswith("measurement:") for unit in _reviews(obs_id))


def test_both_sides_changed_is_one_review_of_that_measurement_and_nothing_is_written(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    other_id = _measurement(image_id, 30.0, 9.0)
    assert _push(cloud.client())["errors"] == []
    cloud.edit_elsewhere("spore_measurements", row["id"], width_um=7.5)
    _edit_measurement(measurement_id, length_um=12.5)
    _edit_measurement(other_id, length_um=31.0)
    cloud.requests.clear()

    _push(cloud.client())

    unit = f"measurement:{row['id']}"
    assert unit in _reviews(obs_id)
    patches = _measurement_patches(cloud)
    assert all(("id", f"eq.{row['id']}") not in p["params"] for p in patches)
    assert _row("spore_measurements", measurement_id)["length_um"] == 12.5
    _pull(cloud.client())
    assert _row("spore_measurements", measurement_id)["width_um"] != 7.5, "a reviewed row is never applied"


def test_a_lost_answer_of_a_landed_measurement_patch_is_acknowledged_without_a_resend(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    _edit_measurement(measurement_id, length_um=12.5)
    cloud.lose_next_measurement_answer = True
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    unit = f"measurement:{row['id']}"
    assert _child_op(unit) is not None
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    assert _measurement_patches(cloud) == []
    assert _child_op(unit) is None
    assert unit not in _reviews(obs_id)


def test_a_pull_never_applies_a_measurement_with_an_unsettled_write(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    _edit_measurement(measurement_id, length_um=12.5)
    cloud.lose_next_measurement_answer = True
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    _edit_measurement(measurement_id, length_um=13.0)       # a newer local edit

    _pull(cloud.client())

    assert _row("spore_measurements", measurement_id)["length_um"] == 13.0
    assert _child_op(f"measurement:{row['id']}") is not None


def test_without_a_row_version_a_measurement_write_is_held_never_blind(two_desktops, tmp_path):
    cloud = MeasurementCloud(versioned=False)
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    _edit_measurement(measurement_id, length_um=12.5)
    cloud.requests.clear()

    result = _push(cloud.client())

    assert _measurement_patches(cloud) == []
    assert any("version" in str(error) for error in result["errors"])


def test_a_bulk_baseline_never_takes_a_cloud_measurement_value_the_local_row_does_not_hold(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    before = cloud_sync.baseline_measurements(obs_cloud_id)[str(row["id"])]
    cloud.edit_elsewhere("spore_measurements", row["id"], length_um=20.0)

    cloud_sync._store_remote_snapshot(cloud.client(), obs_cloud_id)

    assert cloud_sync.baseline_measurements(obs_cloud_id)[str(row["id"])] == before


def test_a_resolution_choosing_the_device_measurement_sends_it_under_its_authority(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    cloud.edit_elsewhere("spore_measurements", row["id"], width_um=7.5)
    _edit_measurement(measurement_id, length_um=12.5)
    _push(cloud.client())
    unit = f"measurement:{row['id']}"
    assert unit in _reviews(obs_id)
    cloud.requests.clear()

    with cloud_sync.resolution_scope(obs_id):
        cloud_sync._push_measurements_for_observation(cloud.client(), obs_id, measurement_ids={measurement_id},
                                                      chosen_local=True)

    [patch] = _measurement_patches(cloud)
    assert patch["payload"]["length_um"] == 12.5


def test_measurement_update_is_no_longer_a_legacy_write_path():
    assert "measurement.update" not in sync_writer.LEGACY_PATHS


# ── Codex S4b round 1 regressions ──────────────────────────────────────────


def test_a_new_cloud_measurement_waits_for_a_collective_review(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, image_id, _measurement_id, row = _linked_measurement(tmp_path, cloud)
    cloud.insert_legacy_row("spore_measurements", image_id=row["image_id"], length_um=30.0, width_um=9.0,
                            measurement_type="manual", sync_key="9b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a1b")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["measurements"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()

    result = cloud_sync._import_remote_measurements_for_observation(
        cloud.client(), obs_id, _row("observations", obs_id)["cloud_id"])

    assert result["conflict"] is True
    assert len(MeasurementDB.get_measurements_for_image(image_id)) == 1


def test_an_unimported_cloud_measurement_is_never_baselined(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, image_id, _measurement_id, row = _linked_measurement(tmp_path, cloud)
    new = cloud.insert_legacy_row("spore_measurements", image_id=row["image_id"], length_um=30.0, width_um=9.0,
                                  measurement_type="manual", sync_key="9b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a1c")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]

    cloud_sync._store_remote_snapshot(cloud.client(), obs_cloud_id)

    assert str(new["id"]) not in cloud_sync.baseline_measurements(obs_cloud_id)


def test_a_settled_lost_measurement_write_still_owes_its_jobs(two_desktops, tmp_path, monkeypatch):
    cloud = MeasurementCloud()
    monkeypatch.setattr(cloud_sync, "run_jobs", lambda *a, **k: {})
    obs_id, _image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    conn = get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_pending_jobs WHERE observation_id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    _edit_measurement(measurement_id, length_um=12.5)
    cloud.lose_next_measurement_answer = True
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    conn = get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_pending_jobs WHERE observation_id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()

    _push(cloud.client())                       # the lost answer is settled from its record

    assert {"mosaic", "spore_summary"} <= set(_pending_jobs(obs_id))


# ── Codex S4b round 2 regressions ──────────────────────────────────────────


def test_an_applied_cloud_measurement_is_its_own_baseline_whatever_the_bulk_snapshot_does(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    cloud.edit_elsewhere("spore_measurements", row["id"], length_um=12.0)

    cloud_sync._import_remote_measurements_for_observation(cloud.client(), obs_id, obs_cloud_id)

    assert _row("spore_measurements", measurement_id)["length_um"] == 12.0
    assert cloud_sync.baseline_measurements(obs_cloud_id)[str(row["id"])]["length_um"] == 12.0


def test_a_skipped_reviewed_measurement_leaves_no_transaction_open(two_desktops, tmp_path):
    cloud = MeasurementCloud()
    obs_id, image_id, measurement_id, row = _linked_measurement(tmp_path, cloud)
    cloud.edit_elsewhere("spore_measurements", row["id"], length_um=12.0)
    cloud_sync.record_child_review(obs_id, [f"measurement:{row['id']}"], reasons=["test"])

    cloud_sync._import_remote_measurements_for_observation(cloud.client(), obs_id,
                                                           _row("observations", obs_id)["cloud_id"])

    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")          # nothing still holds the write lock
        conn.rollback()
    finally:
        conn.close()


def test_the_media_key_guard_pins_the_exact_value_read():
    from utils.cloud_sync_impl import reconcile_child
    from utils.cloud_sync_impl.sync_writer import ChildOp

    op = ChildOp(op_id=1, observation_id=1, kind="measurement", unit_key="measurement:7", op="patch",
                 authority="automatic", link_generation=0, expected_row_version=3,
                 sent={"image_key": "u/new.webp", "thumb_key": "u/new_thumb.webp"},
                 before={"image_id": "9", "image_key": "", "thumb_key": None}, precondition="row_version=eq.3")

    class _Client:
        user_id = "u"

    path = reconcile_child._row_path(_Client(), op, "7")
    assert "image_key=eq." in path and "image_key=is.null" not in path
    assert "thumb_key=is.null" in path
