"""What a sync says it did, and what its local checks cost.

- An accepted cloud write is a real change of the sync's result, whichever
  path sent it; a sync that sends nothing reports none.
- The checks before a push read all observations in a few queries: they run
  beside a busy UI, where every separate database call may wait.

The cloud is the in-memory double of ``test_sync_key_child_identity``; these
tests prove the client's accounting against it, not live server behaviour.
"""

from __future__ import annotations

import json

import pytest

from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _desktop_edit
from tests.test_sync_key_child_identity import (
    _image,
    _measurement,
    _observation,
    _push_summary,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_s4_child_ops import VersionedCloud
from utils import cloud_sync


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a, **_k: None)


def _execute(sql, params=()):
    conn = get_connection()
    try:
        conn.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


def _sync(cloud) -> dict:
    """One push; its result as the UI judges it."""
    first, second = _push_summary(cloud.client())
    result, summary = (first, second) if "errors" in first else (second, first)
    assert result["errors"] == []
    return cloud_sync.summarize_sync_change_activity({**result, "sync_summary": summary})


def _synced(tmp_path, cloud, name="a", **values):
    obs_id = _observation(**values)
    image_id = _image(obs_id, tmp_path, image_type="microscope", name=f"{name}.jpg",
                      captured_at="2026-07-12 19:45:00")
    measurement_id = _measurement(image_id, length=10.0)
    _sync(cloud)
    return obs_id, image_id, measurement_id


# ── What was sent is counted ─────────────────────────────────────────────────


def test_a_sent_note_is_a_real_change_and_the_next_sync_is_not(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurement_id = _synced(tmp_path, cloud)

    _desktop_edit(obs_id, notes="Found by the stream")
    activity = _sync(cloud)
    assert activity["observations_metadata_patched"] == 1
    assert activity["any_real_change"] is True

    activity = _sync(cloud)
    assert activity["any_real_change"] is False
    assert activity["cloud_writes"] == 0


def test_a_checked_observation_with_nothing_to_send_is_a_no_op(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurement_id = _synced(tmp_path, cloud)
    _execute("UPDATE observations SET sync_status = 'dirty' WHERE id = ?", (obs_id,))

    activity = _sync(cloud)

    assert (activity["observations_checked"], activity["observations_checked_noop"]) == (1, 1)
    assert activity["observations_metadata_patched"] == 0
    assert activity["any_real_change"] is False


def test_a_sent_photo_detail_is_a_real_change(two_desktops, tmp_path):
    from database.models import ImageDB

    cloud = VersionedCloud()
    _obs_id, image_id, _measurement_id = _synced(tmp_path, cloud)
    ImageDB.update_image(image_id, notes="gill edge")

    activity = _sync(cloud)

    assert activity["cloud_writes"] >= 1
    assert activity["observations_metadata_patched"] == 0
    assert activity["any_real_change"] is True


def test_a_name_sent_after_an_interrupted_create_is_a_real_change(two_desktops):
    from tests import test_cloud_sync_create_marker as creates

    cloud = creates.MarkerCloud()
    local_id = creates._create()
    creates._make_proven(local_id)
    cloud.timeout_after_next_insert = True
    summaries = []
    for _sync_number in range(3):
        summary = cloud_sync._new_sync_summary()
        with cloud_sync._cloud_sync_summary_scope(summary):
            assert creates._push(cloud.client())["errors"] == []
        summaries.append(cloud_sync.summarize_sync_change_activity({"sync_summary": summary}))
        if len(summaries) == 2:
            assert len(creates._saves(cloud)) == 1, "the second sync sent the name"

    assert [activity["any_real_change"] for activity in summaries[1:]] == [True, False]


def test_a_picture_release_counts_only_when_the_server_released_it(two_desktops, tmp_path):
    from tests import test_photo_picture_release as releases

    cloud, _obs_id, image_id, _m, _obs = releases._linked_full(tmp_path)
    releases._untick(image_id)
    counted = []
    for status in ("row_changed", None):
        cloud.release_status = status
        summary = cloud_sync._new_sync_summary()
        with cloud_sync._cloud_sync_summary_scope(summary):
            releases._push(cloud.client(), images=False)
        counted.append(summary["cloud_writes"])

    assert counted[0] == 0
    assert counted[1] >= 1


@pytest.mark.parametrize("path,status,text,counted", [
    ("photo.storage_keys", 200, '[{"id": 1}]', 1),
    ("photo.storage_keys", 204, "", 1),
    ("photo.storage_keys", 200, "[]", 0),          # the row filter matched nothing
    ("photo.storage_keys", 409, '{"code": "x"}', 0),
    ("photo.key_reservation", 200, '[{"id": 1}]', 0),
])
def test_only_an_accepted_change_is_counted(path, status, text, counted):
    from types import SimpleNamespace

    from utils.cloud_sync_impl.sync_writer import legacy_ticket, send_once

    url = "https://example.invalid/rest/v1/observation_images?id=eq.1&user_id=eq.u1"
    body = {"notes": "a"}
    ticket = legacy_ticket(path, account="u1", method="PATCH", url=url, json_body=body)
    summary = cloud_sync._new_sync_summary()
    with cloud_sync._cloud_sync_summary_scope(summary):
        send_once(lambda *_a, **_k: SimpleNamespace(status_code=status, text=text), ticket, "PATCH", url,
                  account="u1", json_body=body)
    assert summary["cloud_writes"] == counted


# ── The checks before a push ─────────────────────────────────────────────────


def _capture_scan() -> list[int]:
    before = _statuses()
    marked = cloud_sync._mark_cloud_observations_dirty_for_image_capture_time_changes()
    changed = [obs_id for obs_id, status in _statuses().items() if status != before[obs_id]]
    assert marked == len(changed)
    return changed


def _statuses() -> dict[int, str]:
    conn = get_connection()
    try:
        return dict(conn.execute("SELECT id, sync_status FROM observations").fetchall())
    finally:
        conn.close()


def test_a_capture_time_missing_from_the_acknowledged_entry_marks_only_its_observation(two_desktops, tmp_path):
    cloud = VersionedCloud()
    old, old_image, _m = _synced(tmp_path, cloud, "a")
    _synced(tmp_path, cloud, "b")
    assert _capture_scan() == []

    # As a build before capture times stored it: no such key in the entry.
    conn = get_connection()
    [(text,)] = conn.execute("SELECT entry FROM sync_photo_media_signatures WHERE image_id = ?",
                             (old_image,)).fetchall()
    conn.close()
    entry = json.loads(text)
    assert entry["image"].pop("captured_at")
    _execute("UPDATE sync_photo_media_signatures SET entry = ? WHERE image_id = ?", (json.dumps(entry), old_image))

    assert _capture_scan() == [old]


def test_a_photo_never_acknowledged_or_with_another_time_is_marked(two_desktops, tmp_path):
    cloud = VersionedCloud()
    lost, lost_image, _m = _synced(tmp_path, cloud, "a")
    moved, moved_image, _m = _synced(tmp_path, cloud, "b")
    unreadable, unreadable_image, _m = _synced(tmp_path, cloud, "c")
    _execute("DELETE FROM sync_photo_media_signatures WHERE image_id = ?", (lost_image,))
    _execute("UPDATE images SET captured_at = '2026-07-13 08:00:00' WHERE id = ?", (moved_image,))
    _execute("UPDATE images SET captured_at = 'not a time' WHERE id = ?", (unreadable_image,))

    assert _capture_scan() == [lost, moved]
    assert _row("observations", unreadable)["sync_status"] == "synced"


def _owed_ids(count_into: list | None = None) -> list[int]:
    conn = get_connection()
    try:
        if count_into is not None:
            conn.set_trace_callback(count_into.append)
        return cloud_sync.owed_observation_ids(conn.cursor())
    finally:
        conn.close()


def test_the_push_selects_exactly_the_observations_whose_jobs_are_owed(two_desktops, tmp_path):
    cloud = VersionedCloud()
    quiet, _i, _m = _synced(tmp_path, cloud, "a")
    edited, _i, measurement = _synced(tmp_path, cloud, "b")
    hidden, _i, _m = _synced(tmp_path, cloud, "c")
    unverified, _i, _m = _synced(tmp_path, cloud, "d")
    assert _owed_ids() == []

    _execute("UPDATE spore_measurements SET length_um = length_um + 1 WHERE id = ?", (measurement,))
    _execute("UPDATE observations SET spore_data_visibility = 'private' WHERE id = ?", (hidden,))
    _execute("DELETE FROM observation_sync_job_outputs WHERE observation_id = ?", (unverified,))

    conn = get_connection()
    one_by_one = [obs_id for obs_id in (quiet, edited, hidden, unverified)
                  if cloud_sync.owed_jobs(conn.cursor(), obs_id)]
    conn.close()
    assert _owed_ids() == one_by_one == [edited, hidden, unverified]


def test_the_checks_cost_the_same_number_of_queries_for_more_observations(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()

    def queries() -> tuple[int, int]:
        owed: list = []
        assert _owed_ids(owed) == []
        scan: list = []
        real = cloud_sync.get_connection

        def traced():
            conn = real()
            conn.set_trace_callback(scan.append)
            return conn

        with monkeypatch.context() as patch:
            patch.setattr(cloud_sync, "get_connection", traced)
            assert _capture_scan() == []
        return len(owed), len(scan)

    _synced(tmp_path, cloud, "a")
    one = queries()
    assert min(one) > 0
    for name in "bcd":
        _synced(tmp_path, cloud, name)
    assert queries() == one
