"""S4b: automatic jobs (the public spore mosaic, the spore summaries) with a
persisted pending state, and the widening hold (redesign §2 "pending job",
V5, V8; owner decision 2026-12-18 "deferred jobs keep a persisted pending
state and block unsafe widening until done").

The cloud is the in-memory PostgREST double of ``test_sync_key_child_identity``
with the D6 version half; the mosaic and summary writers are replaced by
recorders (their own suites cover them). A mock transport: these tests prove
the client flow, not live server behavior.
"""

from __future__ import annotations

from database import observation_sync_state as state
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _desktop_edit, _pull
from tests.test_sync_key_child_identity import (
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_s4_child_ops import VersionedCloud
from tests.test_sync_s4b_measurements import _edit_measurement
from utils import cloud_sync


class JobRecorder:
    """Stands in for the mosaic and summary writers."""

    def __init__(self, monkeypatch, *, mosaic="generated", summary="synced"):
        self.mosaic_status = mosaic
        self.summary_status = summary
        self.calls: list[tuple[str, int]] = []
        monkeypatch.setattr(cloud_sync, "_push_spore_mosaic_for_observation", self._mosaic)
        monkeypatch.setattr(cloud_sync, "sync_observation_spore_summaries", self._summary)

    def _mosaic(self, client, observation_id, cloud_id, **_kw):
        self.calls.append(("mosaic", int(observation_id)))
        if isinstance(self.mosaic_status, Exception):
            raise self.mosaic_status
        return self.mosaic_status

    def _summary(self, client, *, local_observation_id, **_kw):
        self.calls.append(("spore_summary", int(local_observation_id)))
        return {"status": self.summary_status}


def _pending(obs_id) -> dict:
    conn = get_connection()
    try:
        return state.pending_jobs(conn.cursor(), obs_id)
    finally:
        conn.close()


def _measured_observation(tmp_path, cloud, **obs_values):
    obs_id = _observation(**obs_values)
    image_id = _image(obs_id, tmp_path, image_type="microscope", name="m.jpg")
    measurement_id = _measurement(image_id)
    _push(cloud.client())
    return obs_id, image_id, measurement_id


def test_a_measurement_edit_owes_the_jobs_and_the_sync_that_runs_them_ends_them(
        two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch)
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud)
    jobs.calls.clear()
    _edit_measurement(measurement_id, length_um=12.5)

    assert _push(cloud.client())["errors"] == []

    assert ("mosaic", obs_id) in jobs.calls and ("spore_summary", obs_id) in jobs.calls
    assert _pending(obs_id) == {}


def test_a_failed_job_keeps_its_record_and_the_next_sync_runs_it_again(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch, mosaic="fail_upload")
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud)
    assert "mosaic" in _pending(obs_id)

    jobs.mosaic_status = "generated"
    jobs.calls.clear()
    _push(cloud.client())          # visited for its owed job (a media sync)

    assert ("mosaic", obs_id) in jobs.calls
    assert "mosaic" not in _pending(obs_id)


def test_a_job_whose_inputs_are_reviewed_waits_and_keeps_its_record(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch)
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud)
    measurement_cloud_id = _row("spore_measurements", measurement_id)["cloud_id"]
    cloud_sync.record_jobs_owed(obs_id, ("mosaic",), reason="test")
    cloud_sync.record_child_review(obs_id, [f"measurement:{measurement_cloud_id}"], reasons=["test"])
    jobs.calls.clear()

    outcome = cloud_sync.run_jobs(cloud.client(), obs_id, errors=[])

    assert jobs.calls == []
    assert outcome["held"] and "mosaic" in _pending(obs_id)


def test_an_edit_while_the_job_runs_leaves_it_owed(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch)
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud)
    cloud_sync.record_jobs_owed(obs_id, ("mosaic",), reason="test")

    def mosaic_while_editing(client, observation_id, cloud_id, **_kw):
        _edit_measurement(measurement_id, length_um=33.0)       # inputs move under the job
        return "generated"

    monkeypatch.setattr(cloud_sync, "_push_spore_mosaic_for_observation", mosaic_while_editing)

    cloud_sync.run_jobs(cloud.client(), obs_id, errors=[], only=("mosaic",))

    assert "mosaic" in _pending(obs_id), "its output was for inputs that moved"


def test_an_empty_input_set_is_done_only_when_no_older_mosaic_is_delivered(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch, mosaic="skip_no_eligible_measurements")
    obs_id, _image_id, _measurement_id = _measured_observation(tmp_path, cloud)
    cloud_sync.record_jobs_owed(obs_id, ("mosaic",), reason="test")
    monkeypatch.setattr(cloud_sync, "_delivered_mosaic_exists", lambda client, cloud_id: True)

    cloud_sync.run_jobs(cloud.client(), obs_id, errors=[], only=("mosaic",))
    assert "mosaic" in _pending(obs_id), "an older mosaic may still show removed spores"

    monkeypatch.setattr(cloud_sync, "_delivered_mosaic_exists", lambda client, cloud_id: False)
    cloud_sync.run_jobs(cloud.client(), obs_id, errors=[], only=("mosaic",))
    assert "mosaic" not in _pending(obs_id)


def test_a_widening_waits_for_a_pending_mosaic_and_the_rest_of_the_save_goes(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch, mosaic="fail_upload")
    obs_id, _image_id, _measurement_id = _measured_observation(tmp_path, cloud, sharing_scope="private")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    assert "mosaic" in _pending(obs_id)
    _desktop_edit(obs_id, notes="a new note", sharing_scope="public")

    result = _push(cloud.client())

    [cloud_row] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_row["notes"] == "a new note", "the rest of the save went"
    assert cloud_row["visibility"] == "private", "the widening waits for the mosaic"
    assert any("widening" in str(error) for error in result["errors"])

    jobs.mosaic_status = "generated"
    _push(cloud.client())
    [cloud_row] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_row["visibility"] == "public", "sent by the sync that acknowledged the mosaic"
    assert _pending(obs_id) == {}


def test_publishing_a_draft_is_a_widening(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    JobRecorder(monkeypatch, mosaic="fail_upload")
    obs_id, _image_id, _measurement_id = _measured_observation(tmp_path, cloud, sharing_scope="public",
                                                               is_draft=1)
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    _desktop_edit(obs_id, is_draft=0)

    _push(cloud.client())

    [cloud_row] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_row["is_draft"] is True


def test_a_pull_that_applies_a_cloud_measurement_owes_the_jobs(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    obs_id, image_id, measurement_id = _measured_observation(tmp_path, cloud)
    conn = get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_pending_jobs WHERE observation_id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    cloud.edit_elsewhere("spore_measurements", int(_row("spore_measurements", measurement_id)["cloud_id"]),
                         length_um=21.0)
    monkeypatch.setattr(cloud_sync, "run_jobs", lambda *a, **k: {})     # the owed jobs stay visible

    _push(cloud.client())
    _pull(cloud.client())

    assert _row("spore_measurements", measurement_id)["length_um"] == 21.0
    assert {"mosaic", "spore_summary"} <= set(_pending(obs_id))


# ── Codex S4b round 1 regressions ──────────────────────────────────────────


def test_the_held_widening_save_never_resends_a_value_the_first_save_replaced(two_desktops, tmp_path,
                                                                              monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch)
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud, notes="old",
                                                             sharing_scope="private")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web edit")
    _desktop_edit(obs_id, sharing_scope="public")
    _edit_measurement(measurement_id, length_um=12.5)       # unsent child work holds the widening

    _push(cloud.client())

    [cloud_row] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_row["notes"] == "web edit", "the web edit the first save accepted stays"
    assert cloud_row["visibility"] == "public", "the second save sent only the held widening"
    del jobs


def test_a_media_free_sync_never_sends_a_widening_held_for_unsent_children(two_desktops, tmp_path,
                                                                           monkeypatch):
    cloud = VersionedCloud()
    JobRecorder(monkeypatch)
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud, sharing_scope="private")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    _desktop_edit(obs_id, sharing_scope="public")
    _edit_measurement(measurement_id, length_um=12.5)

    _push(cloud.client(), images=False)                     # Refresh: no child work is sent

    [cloud_row] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_row["visibility"] == "private"
    assert _row("observations", obs_id)["sync_status"] != "synced", "the held widening keeps it pending"


def test_a_job_checks_its_locks_again_when_it_starts(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch)
    obs_id, _image_id, measurement_id = _measured_observation(tmp_path, cloud)
    measurement_cloud_id = _row("spore_measurements", measurement_id)["cloud_id"]
    cloud_sync.record_jobs_owed(obs_id, ("mosaic", "spore_summary"), reason="test")

    def mosaic_then_review(client, observation_id, cloud_id, **_kw):
        cloud_sync.record_child_review(obs_id, [f"measurement:{measurement_cloud_id}"], reasons=["test"])
        return "generated"

    monkeypatch.setattr(cloud_sync, "_push_spore_mosaic_for_observation", mosaic_then_review)
    jobs.calls.clear()

    cloud_sync.run_jobs(cloud.client(), obs_id, errors=[])

    assert ("spore_summary", obs_id) not in jobs.calls
    assert "spore_summary" in _pending(obs_id)


def test_a_missing_summary_table_is_no_acknowledged_output(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    JobRecorder(monkeypatch, summary="skip_table_missing")
    obs_id, _image_id, _measurement_id = _measured_observation(tmp_path, cloud)

    assert "spore_summary" in _pending(obs_id)


def test_a_reviewed_spore_data_visibility_holds_the_jobs(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    jobs = JobRecorder(monkeypatch)
    obs_id, _image_id, _measurement_id = _measured_observation(tmp_path, cloud)
    cloud_sync.record_jobs_owed(obs_id, ("mosaic",), reason="test")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["spore_data_visibility"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    jobs.calls.clear()

    outcome = cloud_sync.run_jobs(cloud.client(), obs_id, errors=[])

    assert outcome["held"] and jobs.calls == []


def test_an_unmeasured_local_microscope_slide_never_holds_a_widening(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    JobRecorder(monkeypatch)
    obs_id = _observation(sharing_scope="private")
    _push(cloud.client())
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    _image(obs_id, tmp_path, image_type="microscope", name="slide.jpg")
    _desktop_edit(obs_id, sharing_scope="public")

    _push(cloud.client(), images=False)

    [cloud_row] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_row["visibility"] == "public"
