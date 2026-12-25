"""R3: the derived jobs (the public spore mosaic, the spore summaries, the
cover keys), the retirement of outdated mosaics, the widening hold and the
privacy hold (redesign §11.4, owner decisions 2026-12-22).

The cloud is the in-memory PostgREST and Worker double of
``test_sync_key_child_identity``; mosaics are rendered for real from small
photos. These tests prove the client's flow against that double, not live
server behaviour.
"""

from __future__ import annotations

import json

import pytest
import requests

from database import observation_sync_state as state
from database.models import ImageDB
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _desktop_edit, _pull
from tests.test_sync_key_child_identity import (
    _MOSAICS,
    _SUMMARIES,
    _TILES,
    USER_ID,
    _error,
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_s4_child_ops import VersionedCloud
from utils import cloud_sync
from utils.cloud_sync_impl import jobs, spore_mosaic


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


def _owed(obs_id) -> set[str]:
    conn = get_connection()
    try:
        return set(cloud_sync.owed_jobs(conn.cursor(), obs_id))
    finally:
        conn.close()


def _measured(tmp_path, cloud, *, count=2, **values):
    """A linked observation with one microscope photo and its spores, synced."""
    obs_id = _observation(**values)
    image_id = _image(obs_id, tmp_path, image_type="microscope", name=f"m{obs_id}.jpg")
    measurements = [_measurement(image_id, length=10.0 + n) for n in range(count)]
    result = _push(cloud.client())
    assert result["errors"] == []
    assert _owed(obs_id) == set()
    return obs_id, image_id, measurements


def _cloud_id(obs_id) -> str:
    return str(_row("observations", obs_id)["cloud_id"])


def _cloud_obs(cloud, obs_id) -> dict:
    return next(r for r in cloud.rows("observations") if str(r["id"]) == _cloud_id(obs_id))


def _mosaics(cloud, obs_id) -> list[dict]:
    return [r for r in cloud.derived[_MOSAICS] if str(r["observation_id"]) == _cloud_id(obs_id)]


def _tile_ids(cloud, mosaic) -> set[str]:
    return {str(t["measurement_id"]) for t in cloud.derived[_TILES] if str(t["mosaic_id"]) == str(mosaic["id"])}


def _measurement_cloud_ids(ids) -> set[str]:
    return {str(_row("spore_measurements", i)["cloud_id"]) for i in ids}


def _derived_writes(cloud) -> list[tuple[str, str]]:
    return [(r["method"], r["table"]) for r in cloud.requests
            if r["table"] in cloud.derived and r["method"] != "GET"]


def _mosaic_media(cloud) -> list[tuple[str, str]]:
    return [m for m in cloud.media_requests if "/spore_mosaic" in m[1]]


def _clear(cloud):
    cloud.requests.clear()
    cloud.media_requests.clear()


def _as_after_the_upgrade(*obs_ids):
    """What the released build leaves: the bare signature, no verified output."""
    for obs_id in obs_ids:
        signature = _row("observations", obs_id)["mosaic_signature"].partition(":")[0]
        _execute("UPDATE observations SET mosaic_signature = ? WHERE id = ?", (signature, obs_id))
    _execute("DELETE FROM observation_sync_job_outputs")


def _refuse_mosaic_upload(cloud, status=500):
    from tests.test_sync_key_observation_identity import _FakeResponse

    cloud.fail_media = lambda method, key: (
        _FakeResponse(status, {"error": "refused"}) if method == "PUT" and "/spore_mosaic" in key else None)


def _run_jobs(cloud, obs_id) -> dict:
    """The jobs as a push runs them: after it read the cloud observation."""
    token = state.set_child_write_guard({"guard": None})
    try:
        state.note_cloud_row(obs_id, _cloud_obs(cloud, obs_id))
        return cloud_sync.run_jobs(cloud.client(), obs_id, errors=[])
    finally:
        state.reset_child_write_guard(token)


def _job_run(cloud, obs_id, **overrides):
    """A mosaic job run on the current inputs, outside a push."""
    conn = get_connection()
    try:
        inputs = cloud_sync.load_job_inputs(conn.cursor(), obs_id)
    finally:
        conn.close()
    values = dict(inputs=inputs, rows=inputs.rows, begin=lambda: None)
    values.update(overrides)
    return cloud_sync.JobRun(**values)


# ── The jobs, by digest ──────────────────────────────────────────────────────


def test_a_sync_publishes_the_mosaic_and_the_summary_once(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, measurements = _measured(tmp_path, cloud)

    [mosaic] = _mosaics(cloud, obs_id)
    assert mosaic["storage_key"] in cloud.objects
    assert mosaic["user_id"] == USER_ID and mosaic["tile_width_px"] > 0 and mosaic["common_crop_width_um"] > 0
    assert _tile_ids(cloud, mosaic) == _measurement_cloud_ids(measurements)
    assert [r["n_spores"] for r in cloud.derived[_SUMMARIES]] == [2]

    _clear(cloud)
    assert _push(cloud.client())["errors"] == []
    assert [r for r in cloud.requests if r["table"] in cloud.derived] == [], "nothing is owed: not even a read"


def test_an_edit_owes_both_jobs_and_replaces_the_atlas(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    [old] = [dict(m) for m in _mosaics(cloud, obs_id)]
    from tests.test_sync_s4b_measurements import _edit_measurement
    _edit_measurement(first, length_um=14.0, p1_x=9.0)
    assert _owed(obs_id) == {"mosaic", "spore_summary"}

    assert _push(cloud.client())["errors"] == []

    [new] = _mosaics(cloud, obs_id)
    assert new["id"] == old["id"] and new["storage_key"] != old["storage_key"]
    assert old["storage_key"] not in cloud.objects and new["storage_key"] in cloud.objects
    assert _owed(obs_id) == set()


def test_a_quiet_sync_never_runs_an_owed_job_of_an_untouched_observation(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    _execute("DELETE FROM observation_sync_job_outputs")
    _clear(cloud)
    _push(cloud.client(), images=False)
    assert [r for r in cloud.requests if r["table"] in cloud.derived] == []
    assert _owed(obs_id) == {"mosaic", "spore_summary"}


def test_a_replaced_source_file_owes_the_mosaic(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    from PIL import Image
    Image.new("RGB", (64, 48), (10, 200, 10)).save(_row("images", image_id)["filepath"], format="JPEG")
    assert _owed(obs_id) == {"mosaic"}


def test_a_relink_owes_every_job(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    _execute("UPDATE observations SET sync_link_generation = sync_link_generation + 1 WHERE id = ?", (obs_id,))
    assert _owed(obs_id) == {"mosaic", "spore_summary"}


def test_an_observation_without_spores_owes_nothing(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id = _observation()
    _image(obs_id, tmp_path)
    _push(cloud.client())
    assert _owed(obs_id) == set()


def test_a_job_whose_inputs_change_while_it_runs_stays_owed(two_desktops, tmp_path, monkeypatch):
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    _edit_measurement(first, length_um=14.0)
    real = jobs._run_summary

    def edit_meanwhile(*args, **kwargs):
        result = real(*args, **kwargs)
        _edit_measurement(first, length_um=19.0)
        return result

    monkeypatch.setattr(jobs, "_run_summary", edit_meanwhile)
    _push(cloud.client())
    assert "spore_summary" in _owed(obs_id)


@pytest.mark.parametrize("unit", ["measurement", "photo:*", "spore_data_visibility"])
def test_a_reviewed_input_holds_the_jobs(two_desktops, tmp_path, unit):
    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    _execute("DELETE FROM observation_sync_job_outputs")
    if unit == "measurement":
        unit = f"measurement:{_row('spore_measurements', first)['cloud_id']}"
    conn = get_connection()
    state.record_review(conn.cursor(), obs_id, ["images" if unit == "photo:*" else unit], reasons=["test"])
    conn.commit()
    conn.close()
    _clear(cloud)

    outcome = _run_jobs(cloud, obs_id)

    assert set(outcome["owed"]) == {"mosaic", "spore_summary"}
    assert all("review" in why for why in outcome["reasons"].values())
    # (A review of a child still lets an outdated mosaic be found and deleted.)
    assert _derived_writes(cloud) == [] and _mosaic_media(cloud) == []
    if unit == "spore_data_visibility":
        assert cloud.requests == []


def test_a_missing_summary_table_is_no_verified_output(two_desktops, tmp_path):
    cloud = VersionedCloud()
    cloud.fail_derived = lambda method, table, filters: _error(
        404, "42P01", 'relation "public.observation_spore_summaries" does not exist'
    ) if table == _SUMMARIES else None
    obs_id = _observation()
    _measurement(_image(obs_id, tmp_path, image_type="microscope"))
    _push(cloud.client())
    assert _owed(obs_id) == {"spore_summary"}


# ── What stays on this device is never published ─────────────────────────────


@pytest.mark.parametrize("kept", ["measurement", "photo"])
def test_summaries_and_mosaic_leave_out_what_is_kept_only_here(two_desktops, tmp_path, kept):
    cloud = VersionedCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    parent = image_id if kept == "measurement" else _image(obs_id, tmp_path, image_type="microscope", name="k.jpg")
    private = _measurement(parent, length=99.0)
    conn = get_connection()
    state.record_kept_local(conn.cursor(), kept, private if kept == "measurement" else parent, {"choice": "keep"})
    conn.commit()
    conn.close()
    _execute("DELETE FROM observation_sync_job_outputs")

    _push(cloud.client())

    [summary] = cloud.derived[_SUMMARIES]
    assert summary["n_spores"] == 2 and summary["length_max_um"] < 99.0
    [mosaic] = _mosaics(cloud, obs_id)
    assert _tile_ids(cloud, mosaic) == _measurement_cloud_ids(measurements)
    assert _row("spore_measurements", private)["cloud_id"] in (None, "")


# ── First run after the upgrade ──────────────────────────────────────────────


def test_the_first_run_accepts_matching_mosaics_by_reads_and_rebuilds_only_the_rest(two_desktops, tmp_path):
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    current = [_measured(tmp_path, cloud)[0] for _ in range(2)]
    stale, _image_id, [first, _second] = _measured(tmp_path, cloud)
    _as_after_the_upgrade(*current, stale)
    before = {obs_id: _mosaics(cloud, obs_id) for obs_id in current}
    _clear(cloud)

    assert _push(cloud.client())["errors"] == []
    assert _derived_writes(cloud) == [] and cloud.media_requests == [], "reads only"
    assert all(_owed(obs_id) == set() for obs_id in (*current, stale))

    _as_after_the_upgrade(*current, stale)
    _edit_measurement(first, length_um=17.0, p1_x=8.0)
    _clear(cloud)
    assert _push(cloud.client())["errors"] == []
    assert {key.split("/")[1] for _method, key in _mosaic_media(cloud)} == {_cloud_id(stale)}
    assert {obs_id: _mosaics(cloud, obs_id) for obs_id in current} == before


def test_a_rebuild_with_the_same_pixels_and_tiles_writes_nothing(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    import os
    os.utime(_row("images", image_id)["filepath"], ns=(1, 1))     # restored from a backup, say
    assert _owed(obs_id) == {"mosaic"}
    _clear(cloud)
    assert _push(cloud.client())["errors"] == []
    assert _mosaic_media(cloud) == [] and _derived_writes(cloud) == []
    assert _owed(obs_id) == set()


# ── Retirement ───────────────────────────────────────────────────────────────


def _older_mosaic(cloud, obs_id, *, version=2, key=None):
    key = key or f"{USER_ID}/{_cloud_id(obs_id)}/spore_mosaic_v{version}_00ff.webp"
    row = {"id": 100 + version, "observation_id": int(_cloud_id(obs_id)), "user_id": USER_ID, "version": version,
           "storage_key": key, "width_px": 320, "height_px": 320}
    cloud.derived[_MOSAICS].append(row)
    cloud.objects[key] = 1
    return row


def _deletions(cloud) -> list[str]:
    """Object and atlas-row deletions, in the order they were sent."""
    order = []
    media, handle = cloud.media, cloud.handle

    def spy_media(method, url, **kwargs):
        if method.upper() == "DELETE" and "spore_mosaic" in url:
            order.append("object")
        return media(method, url, **kwargs)

    def spy_handle(method, url, **kwargs):
        if method.upper() == "DELETE" and f"/{_MOSAICS}?" in url:
            order.append("row")
        return handle(method, url, **kwargs)

    cloud.media, cloud.handle = spy_media, spy_handle
    return order


def test_an_older_version_is_deleted_object_first(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    [current] = _mosaics(cloud, obs_id)
    old = _older_mosaic(cloud, obs_id)
    _as_after_the_upgrade(obs_id)
    order = _deletions(cloud)

    assert _push(cloud.client())["errors"] == []

    assert _mosaics(cloud, obs_id) == [current]
    assert old["storage_key"] not in cloud.objects and current["storage_key"] in cloud.objects
    assert order == ["object", "row"]


@pytest.mark.parametrize("narrower", ["friends", "private"])
def test_narrowed_spore_data_deletes_the_mosaic_after_the_narrowing_landed(two_desktops, tmp_path, narrower):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    _desktop_edit(obs_id, spore_data_visibility=narrower)
    seen = []
    cloud.fail_media = lambda method, key: seen.append(
        _cloud_obs(cloud, obs_id)["spore_data_visibility"]) if method == "DELETE" else None

    assert _push(cloud.client())["errors"] == []

    assert _cloud_obs(cloud, obs_id)["spore_data_visibility"] == narrower
    assert seen == [narrower], "the narrowing went first"
    assert _mosaics(cloud, obs_id) == [] and cloud.derived[_TILES] == []
    assert not [key for key in cloud.objects if "/spore_mosaic" in key]
    assert _owed(obs_id) == set()


def test_removing_the_last_measured_photo_deletes_the_mosaic_and_the_summaries(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    ImageDB.delete_image(image_id)

    assert _push(cloud.client())["errors"] == []

    assert _mosaics(cloud, obs_id) == [] and cloud.derived[_SUMMARIES] == []
    assert not [key for key in cloud.objects if "/spore_mosaic" in key]


def _two_photos(tmp_path, cloud):
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    other = _image(obs_id, tmp_path, image_type="microscope", name="other.jpg", )
    removed = _measurement(other, length=15.0)
    assert _push(cloud.client())["errors"] == []
    [mosaic] = _mosaics(cloud, obs_id)
    assert len(_tile_ids(cloud, mosaic)) == 3
    return obs_id, image_id, other, measurements, removed


def test_a_removed_spore_leaves_the_cloud_even_when_the_rebuild_fails(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, other, _measurements, _removed = _two_photos(tmp_path, cloud)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    ImageDB.delete_image(other)
    _refuse_mosaic_upload(cloud)

    _push(cloud.client())

    assert shown["storage_key"] not in cloud.objects
    assert _mosaics(cloud, obs_id) == []
    assert "mosaic" in _owed(obs_id)

    cloud.fail_media = None
    assert _push(cloud.client())["errors"] == []
    [mosaic] = _mosaics(cloud, obs_id)
    assert len(_tile_ids(cloud, mosaic)) == 2 and _owed(obs_id) == set()


@pytest.mark.parametrize("failure", ["refused", "offline"])
def test_a_failed_upload_keeps_the_valid_mosaic(two_desktops, tmp_path, failure):
    cloud = VersionedCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    _measurement(image_id, length=18.0)          # everything shown is still public
    if failure == "refused":
        _refuse_mosaic_upload(cloud)
    else:
        def drop(method, key):
            if method == "PUT" and "/spore_mosaic" in key:
                raise requests.ConnectionError("offline")
        cloud.fail_media = drop
    try:
        _push(cloud.client())
    except cloud_sync.CloudTemporarilyUnavailableError:
        pass

    assert _mosaics(cloud, obs_id) == [shown] and shown["storage_key"] in cloud.objects
    assert _tile_ids(cloud, shown) == _measurement_cloud_ids(measurements)
    assert "mosaic" in _owed(obs_id)
    cloud.fail_media = None
    assert _push(cloud.client())["errors"] == []
    [mosaic] = _mosaics(cloud, obs_id)
    assert len(_tile_ids(cloud, mosaic)) == 3


def test_a_valid_older_mosaic_stays_until_the_new_version_is_stored(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    [shown] = _mosaics(cloud, obs_id)
    shown["version"] = 3                                     # the pipeline moved on since
    _as_after_the_upgrade(obs_id)
    _execute("UPDATE observations SET mosaic_signature = 'older-pipeline' WHERE id = ?", (obs_id,))
    _refuse_mosaic_upload(cloud)
    _push(cloud.client())
    assert [m["version"] for m in _mosaics(cloud, obs_id)] == [3] and shown["storage_key"] in cloud.objects

    cloud.fail_media = None
    assert _push(cloud.client())["errors"] == []
    assert [m["version"] for m in _mosaics(cloud, obs_id)] == [4]


def test_a_missing_source_keeps_a_valid_mosaic_and_releases_the_job(two_desktops, tmp_path):
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, _image_id, other, _measurements, _removed = _two_photos(tmp_path, cloud)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    _measurement(_image_id, length=18.0)
    Path(_row("images", other)["filepath"]).rename(tmp_path / "elsewhere.jpg")
    _clear(cloud)

    _push(cloud.client())

    assert _mosaics(cloud, obs_id) == [shown] and _mosaic_media(cloud) == []
    assert "mosaic" not in _owed(obs_id), "nothing more can be done here: it holds no widening"
    (tmp_path / "elsewhere.jpg").rename(_row("images", other)["filepath"])
    assert _owed(obs_id) == {"mosaic"}, "the file is back: rebuilt"


def test_a_missing_source_deletes_a_mosaic_that_shows_a_removed_spore(two_desktops, tmp_path):
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, image_id, other, _measurements, _removed = _two_photos(tmp_path, cloud)
    ImageDB.delete_image(other)
    Path(_row("images", image_id)["filepath"]).rename(tmp_path / "elsewhere.jpg")

    _push(cloud.client())

    assert _mosaics(cloud, obs_id) == [] and not [key for key in cloud.objects if "/spore_mosaic" in key]
    assert "mosaic" not in _owed(obs_id)


@pytest.mark.parametrize("gone", ["first", "last"])
@pytest.mark.parametrize("recorded", [True, False], ids=["recorded", "older build"])
def test_an_atlas_whose_removed_spore_left_no_tile_is_deleted(two_desktops, tmp_path, recorded, gone):
    """A purge deletes the measurement and its tile; the pixels stay. The
    source file is not here, so nothing replaces the atlas."""
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud, count=3)
    if not recorded:
        _as_after_the_upgrade(obs_id)
    removed = measurements[0 if gone == "first" else -1]
    cloud_id = str(_row("spore_measurements", removed)["cloud_id"])
    cloud.derived[_TILES] = [t for t in cloud.derived[_TILES] if str(t["measurement_id"]) != cloud_id]
    cloud.tables["spore_measurements"] = [m for m in cloud.tables["spore_measurements"] if str(m["id"]) != cloud_id]
    _execute("DELETE FROM spore_measurements WHERE id = ?", (removed,))
    Path(_row("images", image_id)["filepath"]).rename(tmp_path / "elsewhere.jpg")

    _push(cloud.client())

    assert _mosaics(cloud, obs_id) == [] and not [key for key in cloud.objects if "/spore_mosaic" in key]


def test_an_older_builds_valid_atlas_is_kept_while_its_source_is_missing(two_desktops, tmp_path):
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud, count=3)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    _as_after_the_upgrade(obs_id)
    Path(_row("images", image_id)["filepath"]).rename(tmp_path / "elsewhere.jpg")
    _push(cloud.client())
    assert _mosaics(cloud, obs_id) == [shown] and shown["storage_key"] in cloud.objects
    assert "mosaic" not in _owed(obs_id)


def test_a_stop_while_the_atlas_is_replaced_never_leaves_an_unnamed_one(two_desktops, tmp_path):
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    [old] = [dict(m) for m in _mosaics(cloud, obs_id)]
    _edit_measurement(first, length_um=14.0, p1_x=9.0)

    def lose_the_row_update(method, table, filters):
        if method == "PATCH" and table == _MOSAICS:
            raise requests.ConnectionError("offline")

    cloud.fail_derived = lose_the_row_update
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    assert old["storage_key"] not in cloud.objects, "the replaced atlas went while a row still named it"
    cloud.fail_derived = None

    assert _push(cloud.client())["errors"] == []
    [mosaic] = _mosaics(cloud, obs_id)
    assert [key for key in cloud.objects if "/spore_mosaic" in key] == [mosaic["storage_key"]]


def test_an_atlas_switched_without_its_tiles_is_not_proven_by_the_old_ones(two_desktops, tmp_path):
    """The row names the new atlas (A and B), the tiles are still the old
    one's (A); then B is removed and A's file is not here."""
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud, count=1)
    other = _image(obs_id, tmp_path, image_type="microscope", name="b.jpg")
    _measurement(other, length=15.0)
    cloud.fail_derived = lambda method, table, filters: _error(
        400, "57014", "canceling statement") if method == "DELETE" and table == _TILES else None
    _push(cloud.client())
    cloud.fail_derived = None
    [switched] = [dict(m) for m in _mosaics(cloud, obs_id)]
    assert len(_tile_ids(cloud, switched)) == 1
    ImageDB.delete_image(other)
    Path(_row("images", image_id)["filepath"]).rename(tmp_path / "elsewhere.jpg")

    _push(cloud.client())

    assert switched["storage_key"] not in cloud.objects and _mosaics(cloud, obs_id) == []


def test_a_photo_that_does_not_decode_never_replaces_the_atlas_by_a_lesser_one(two_desktops, tmp_path):
    from pathlib import Path

    from PIL import Image

    cloud = VersionedCloud()
    obs_id, _image_id, other, _measurements, _removed = _two_photos(tmp_path, cloud)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    path = Path(_row("images", other)["filepath"])
    Image.effect_noise((640, 480), 90).convert("RGB").save(path, format="JPEG", quality=95)
    path.write_bytes(path.read_bytes()[:20000])         # its header opens, its pixels do not

    outcome = _run_jobs(cloud, obs_id)

    assert outcome["reasons"].get("mosaic") == "fail_build", outcome
    assert _mosaics(cloud, obs_id) == [shown] and shown["storage_key"] in cloud.objects


def test_a_retirement_that_stopped_after_the_object_is_not_taken_for_a_served_atlas(two_desktops, tmp_path):
    """The spore data was made private, the object deleted, the row not; then
    it is public again with the same spores."""
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    _desktop_edit(obs_id, spore_data_visibility="private")
    cloud.fail_derived = lambda method, table, filters: _error(
        500, "XX000", "failed") if method == "DELETE" and table == _MOSAICS else None
    try:
        _push(cloud.client())
    except cloud_sync.CloudSyncError:
        pass
    cloud.fail_derived = None
    [left] = _mosaics(cloud, obs_id)
    assert left["storage_key"] not in cloud.objects
    _desktop_edit(obs_id, spore_data_visibility="public")

    _push(cloud.client())
    assert _push(cloud.client())["errors"] == []

    [mosaic] = _mosaics(cloud, obs_id)
    assert mosaic["storage_key"] in cloud.objects and _owed(obs_id) == set()


def test_an_unreadable_source_is_reported_and_tried_again(two_desktops, tmp_path):
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    Path(_row("images", image_id)["filepath"]).write_bytes(b"not an image")
    _execute("DELETE FROM observation_sync_job_outputs")

    outcome = _run_jobs(cloud, obs_id)

    assert outcome["reasons"]["mosaic"] == "fail_source_unreadable" and "mosaic" in _owed(obs_id)
    assert _mosaics(cloud, obs_id) == [shown]


def test_an_unreadable_source_never_keeps_a_removed_spore_served(two_desktops, tmp_path):
    from pathlib import Path

    cloud = VersionedCloud()
    obs_id, image_id, other, _measurements, _removed = _two_photos(tmp_path, cloud)
    ImageDB.delete_image(other)
    Path(_row("images", image_id)["filepath"]).write_bytes(b"not an image")
    _push(cloud.client())
    assert _mosaics(cloud, obs_id) == [] and not [key for key in cloud.objects if "/spore_mosaic" in key]
    assert "mosaic" in _owed(obs_id)


def test_a_failed_upload_is_an_error_of_the_sync(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    _measurement(image_id, length=18.0)
    _refuse_mosaic_upload(cloud)
    assert any("mosaic could not be updated" in error for error in _push(cloud.client())["errors"])
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_summaries_an_older_build_left_go_with_the_last_measurement(two_desktops, tmp_path):
    """No measurement and no local record is left; the summary still is."""
    cloud = VersionedCloud()
    obs_id, _image_id, measurements = _measured(tmp_path, cloud)
    cloud.derived[_MOSAICS].clear()
    _execute("UPDATE observations SET mosaic_signature = NULL WHERE id = ?", (obs_id,))
    _execute("DELETE FROM observation_sync_job_outputs")
    _execute("DELETE FROM spore_measurements")
    _desktop_edit(obs_id, notes="the deletion touched it")     # (a clean one was cleaned by the released build)
    assert cloud.derived[_SUMMARIES]

    _push(cloud.client(), images=False)

    assert cloud.derived[_SUMMARIES] == [] and _owed(obs_id) == set()


def test_a_crash_between_the_object_and_the_row_is_finished_by_the_next_sync(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    ImageDB.delete_image(image_id)

    class Crash(BaseException):
        pass

    def crash(method, table, filters):
        if method == "DELETE" and table == _MOSAICS:
            raise Crash()

    cloud.fail_derived = crash
    with pytest.raises(Crash):
        _push(cloud.client())
    [left] = _mosaics(cloud, obs_id)
    assert left["storage_key"] not in cloud.objects
    assert "mosaic" in _owed(obs_id)

    cloud.fail_derived = None
    assert _push(cloud.client())["errors"] == []
    assert _mosaics(cloud, obs_id) == [] and _owed(obs_id) == set()


@pytest.mark.parametrize("failure", ["refused", "offline"])
def test_a_failed_object_deletion_keeps_the_row_and_the_job(two_desktops, tmp_path, failure):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    [shown] = [dict(m) for m in _mosaics(cloud, obs_id)]
    ImageDB.delete_image(image_id)
    from tests.test_sync_key_observation_identity import _FakeResponse

    def fail(method, key):
        if method == "DELETE" and "/spore_mosaic" in key:
            if failure == "offline":
                raise requests.ConnectionError("offline")
            return _FakeResponse(403, {"error": "refused"})

    cloud.fail_media = fail
    try:
        _push(cloud.client())
    except cloud_sync.CloudTemporarilyUnavailableError:
        pass
    assert _mosaics(cloud, obs_id) == [shown], "no object without a row that names it"
    assert "mosaic" in _owed(obs_id)
    cloud.fail_media = None
    assert _push(cloud.client())["errors"] == []
    assert _mosaics(cloud, obs_id) == []


@pytest.mark.parametrize("broken", ["mosaics", "tiles", "inventory"])
def test_nothing_is_deleted_on_a_read_that_failed_or_was_refused(two_desktops, tmp_path, broken):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    _older_mosaic(cloud, obs_id)
    _execute("UPDATE observations SET spore_data_visibility = 'private' WHERE id = ?", (obs_id,))
    cloud.edit_elsewhere("observations", int(_cloud_id(obs_id)), spore_data_visibility="private")
    before = (list(cloud.derived[_MOSAICS]), dict(cloud.objects))
    if broken == "inventory":
        cloud.inventory_limits = (0, 0)
    else:
        table = _MOSAICS if broken == "mosaics" else _TILES
        cloud.fail_derived = lambda method, name, filters: _error(
            400, "57014", "canceling statement") if method == "GET" and name == table else None

    outcome = _run_jobs(cloud, obs_id)

    reason = "too_large" if broken == "inventory" else "57014"
    assert "mosaic" in outcome["owed"] and reason in outcome["reasons"]["mosaic"], outcome
    assert (cloud.derived[_MOSAICS], cloud.objects) == before


def test_a_read_that_answers_another_observations_row_deletes_nothing(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    client = cloud.client()
    foreign = {"id": 7, "observation_id": 1, "user_id": USER_ID, "version": 4, "storage_key": "x"}
    monkeypatch.setattr(client, "_get_paginated", lambda path, **_k: [foreign])
    _clear(cloud)
    with pytest.raises(cloud_sync.CloudSyncError):
        cloud_sync._push_spore_mosaic_for_observation(client, _job_run(cloud, obs_id))
    assert cloud.requests == [] and cloud.media_requests == []


def test_a_key_a_photo_or_a_remaining_mosaic_names_is_never_deleted(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    [current] = _mosaics(cloud, obs_id)
    [photo] = cloud.rows("observation_images")
    _older_mosaic(cloud, obs_id, version=2, key=current["storage_key"])
    _older_mosaic(cloud, obs_id, version=3, key=photo["storage_path"])
    _as_after_the_upgrade(obs_id)

    assert _push(cloud.client())["errors"] == []

    assert _mosaics(cloud, obs_id) == [current], "the outdated rows go"
    assert current["storage_key"] in cloud.objects and photo["storage_path"] in cloud.objects


def test_an_object_outside_the_observations_mosaics_is_never_deleted(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    odd = _older_mosaic(cloud, obs_id, key=f"{USER_ID}/1/0_photo.webp")
    _as_after_the_upgrade(obs_id)

    result = _push(cloud.client())

    assert any("not deleted" in error for error in result["errors"])
    assert odd["storage_key"] in cloud.objects and odd in cloud.derived[_MOSAICS]


def test_a_relink_during_the_job_deletes_nothing(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    _older_mosaic(cloud, obs_id)
    _execute("DELETE FROM observation_sync_job_outputs")
    real = spore_mosaic._served_mosaics

    def relink_after_the_read(client, cloud_id):
        served = real(client, cloud_id)
        _execute("UPDATE observations SET sync_link_generation = sync_link_generation + 1 WHERE id = ?", (obs_id,))
        return served

    monkeypatch.setattr(spore_mosaic, "_served_mosaics", relink_after_the_read)
    before = (list(cloud.derived[_MOSAICS]), dict(cloud.objects))
    outcome = _run_jobs(cloud, obs_id)
    assert "changed" in outcome["reasons"]["mosaic"]
    assert (cloud.derived[_MOSAICS], cloud.objects) == before


# ── Widening: last, and never stuck without a reason ─────────────────────────


def test_a_widening_goes_after_the_children_and_the_jobs_in_one_save(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="private")
    _measurement(image_id, length=18.0)
    _desktop_edit(obs_id, sharing_scope="public", notes="with it")
    _clear(cloud)
    order = []
    cloud.fail_derived = lambda method, table, filters: order.append("mosaic") if method == "POST" else None
    real = cloud.saves.handle

    def save(*args):
        if args[1] == "save_observation":
            order.append("save")
        return real(*args)
    cloud.saves.handle = save

    assert _push(cloud.client())["errors"] == []

    assert order[-1] == "save" and order.count("save") == 1
    row = _cloud_obs(cloud, obs_id)
    assert (row["visibility"], row["notes"]) == ("public", "with it")


@pytest.mark.parametrize("edit", [{"sharing_scope": "public"}, {"is_draft": 0}])
def test_a_widening_waits_for_a_failed_mosaic_with_a_visible_reason(two_desktops, tmp_path, edit):
    cloud = VersionedCloud()
    start = {"sharing_scope": "private"} if "sharing_scope" in edit else {"sharing_scope": "public", "is_draft": 1}
    obs_id, image_id, _measurements = _measured(tmp_path, cloud, **start)
    before = _cloud_obs(cloud, obs_id)
    _measurement(image_id, length=18.0)
    _desktop_edit(obs_id, notes="a new note", **edit)
    _refuse_mosaic_upload(cloud)

    for _sync in range(3):          # however long the job cannot complete
        errors = _push(cloud.client())["errors"]
        row = _cloud_obs(cloud, obs_id)
        assert (row["visibility"], row.get("is_draft")) == (before["visibility"], before.get("is_draft"))
        assert any("widening" in error and "fail_upload" in error for error in errors), errors
        assert _row("observations", obs_id)["sync_status"] == "dirty"
    assert row["notes"] == "a new note", "the rest of the save went"

    cloud.fail_media = None
    assert _push(cloud.client())["errors"] == []
    row = _cloud_obs(cloud, obs_id)
    assert row["visibility"] == "public" and ("is_draft" not in edit or row["is_draft"] is False)


def test_a_wider_audience_beside_narrower_spore_data_is_not_stuck(two_desktops, tmp_path):
    """The narrowing goes first, in the first save; the widening waits one sync."""
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="private")
    _desktop_edit(obs_id, sharing_scope="public", spore_data_visibility="private")

    _push(cloud.client())
    row = _cloud_obs(cloud, obs_id)
    assert (row["visibility"], row["spore_data_visibility"]) == ("private", "private")
    assert _mosaics(cloud, obs_id) == []

    assert _push(cloud.client())["errors"] == []
    assert _cloud_obs(cloud, obs_id)["visibility"] == "public"


def test_a_media_free_sync_holds_a_widening_over_unsent_measurements(two_desktops, tmp_path):
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud, sharing_scope="private")
    _desktop_edit(obs_id, sharing_scope="public")
    _edit_measurement(first, length_um=12.5)

    _push(cloud.client(), images=False)

    assert _cloud_obs(cloud, obs_id)["visibility"] == "private"
    assert _row("observations", obs_id)["sync_status"] != "synced"
    assert _push(cloud.client())["errors"] == []
    assert _cloud_obs(cloud, obs_id)["visibility"] == "public"


def test_an_unmeasured_local_microscope_slide_never_holds_a_widening(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id = _observation(sharing_scope="private")
    _push(cloud.client())
    _image(obs_id, tmp_path, image_type="microscope", name="slide.jpg")
    _desktop_edit(obs_id, sharing_scope="public")

    _push(cloud.client(), images=False)

    assert _cloud_obs(cloud, obs_id)["visibility"] == "public"


def test_the_widening_is_checked_in_the_transaction_that_records_the_save(two_desktops, tmp_path, monkeypatch):
    """A photo removal queued after the classification and before the record."""
    from utils.cloud_sync_impl import observation_save_push

    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="private")
    _desktop_edit(obs_id, sharing_scope="public")
    real = observation_save_push.record_save_attempt
    calls = []

    def remove_first(guard, attempt, **kwargs):
        if not calls:
            _execute("INSERT INTO image_tombstones (deleted_cloud_id, deleted_at, local_observation_id, intent) "
                     "VALUES ('999', 'now', ?, 'local')", (obs_id,))
        calls.append(sorted(attempt["request"]["changes"]))
        return real(guard, attempt, **kwargs)

    monkeypatch.setattr(observation_save_push, "record_save_attempt", remove_first)
    errors = _push(cloud.client())["errors"]

    assert _cloud_obs(cloud, obs_id)["visibility"] == "private"
    assert any("queued photo removal" in error for error in errors)
    assert "visibility" in calls[0] and "visibility" not in calls[-1]


def test_a_waiting_widening_is_checked_again_at_its_delivery(two_desktops, tmp_path):
    from utils.cloud_sync_impl import observation_save_push

    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="private")
    remote = _cloud_obs(cloud, obs_id)
    attempt = {"mutation_id": "m", "remote": remote, "deliveries": 1,
               "request": {"cloud_id": remote["id"], "expected_row_version": 1, "mutation_id": "m",
                           "changes": {"visibility": "public"}}}
    assert observation_save_push.attempt_widens(attempt)
    assert not observation_save_push.attempt_widens({**attempt, "request": {"changes": {"visibility": "private"}}})
    _execute("DELETE FROM observation_sync_job_outputs")
    cloud.requests.clear()

    stopped = observation_save_push._dispatch(cloud.client(), obs_id, attempt)

    assert str(stopped) == observation_save_push.WIDENING_HELD
    assert attempt["state"] == observation_save_push.STATE_RECOVERY, "an earlier delivery is settled, not resent"
    assert cloud.requests == []


@pytest.mark.parametrize("change", ["note", "file"])
def test_a_widening_waits_for_an_unsent_change_of_a_photo(two_desktops, tmp_path, change):
    """A Refresh sends no media: publishing now would show the old photo."""
    from PIL import Image

    cloud = VersionedCloud()
    obs_id = _observation(sharing_scope="private")
    image_id = _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == []
    if change == "note":
        ImageDB.update_image(image_id, notes="without the address")
    else:
        Image.new("RGB", (64, 48), (1, 2, 3)).save(_row("images", image_id)["filepath"], format="JPEG")
    _desktop_edit(obs_id, sharing_scope="public")

    errors = _push(cloud.client(), images=False)["errors"]
    assert _cloud_obs(cloud, obs_id)["visibility"] == "private"
    assert any(f"photo {image_id}" in error for error in errors), errors

    assert _push(cloud.client())["errors"] == []
    assert _cloud_obs(cloud, obs_id)["visibility"] == "public"


def test_a_waiting_widening_is_not_delivered_when_the_children_cannot_be_read(two_desktops, tmp_path):
    from utils.cloud_sync_impl import observation_save_push

    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="private")
    _desktop_edit(obs_id, sharing_scope="public")
    remote = _cloud_obs(cloud, obs_id)
    guard = cloud_sync.read_guard(obs_id)
    request = observation_save_push.wire.SaveRequest(
        cloud_id=remote["id"], expected_row_version=remote["row_version"],
        mutation_id=observation_save_push.wire.new_mutation_id(), changes={"visibility": "public"})
    attempt = observation_save_push.new_attempt(
        guard, request, observation_save_push.Classification({"visibility": "send"}, {}),
        _row("observations", obs_id), remote, {"visibility"})
    attempt.update(state=observation_save_push.STATE_WAITING, deliveries=1)
    assert cloud_sync.record_save_attempt(guard, attempt)
    cloud.inventory_limits = (0, 0)

    _push(cloud.client())

    assert _cloud_obs(cloud, obs_id)["visibility"] == "private"


@pytest.mark.parametrize("images", [True, False], ids=["sync", "refresh"])
def test_publishing_never_shows_a_removed_photo_as_the_cover(two_desktops, tmp_path, images):
    cloud = VersionedCloud()
    obs_id = _observation(sharing_scope="private")
    image_id = _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == [] and _cloud_obs(cloud, obs_id)["image_key"]
    ImageDB.delete_image(image_id)
    _desktop_edit(obs_id, sharing_scope="public")

    _push(cloud.client(), images=images)

    row = _cloud_obs(cloud, obs_id)
    assert (row["visibility"], row["image_key"], row["thumb_key"]) == ("public", None, None)


def test_a_file_never_acknowledged_here_holds_a_widening_until_a_media_sync(two_desktops, tmp_path):
    """The upload was interrupted before its receipt; the file is replaced."""
    from PIL import Image

    cloud = VersionedCloud()
    obs_id = _observation(sharing_scope="private")
    image_id = _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == []
    _execute("DELETE FROM sync_photo_media_signatures")
    Image.new("RGB", (64, 48), (1, 2, 3)).save(_row("images", image_id)["filepath"], format="JPEG")
    _desktop_edit(obs_id, sharing_scope="public")

    _push(cloud.client(), images=False)
    assert _cloud_obs(cloud, obs_id)["visibility"] == "private"
    _clear(cloud)
    assert _push(cloud.client())["errors"] == []
    assert _cloud_obs(cloud, obs_id)["visibility"] == "public"
    assert [m for m in cloud.media_requests if m[0] == "PUT"], "the replacement went first"


# ── The privacy hold compares with the cloud row as read ─────────────────────


def test_a_web_re_widening_after_a_landed_narrowing_holds_every_child_write(two_desktops, tmp_path):
    """The narrowing under review landed; the web makes the observation
    public again: no photo or measurement of it is written, and nothing is
    narrowed again for the same edit."""
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    obs_id, image_id, [first, _second] = _measured(tmp_path, cloud, sharing_scope="public", notes="old")
    row_id = int(_cloud_id(obs_id))
    cloud.edit_elsewhere("observations", row_id, notes="web")
    _desktop_edit(obs_id, sharing_scope="private", notes="desktop")
    _push(cloud.client())
    assert _cloud_obs(cloud, obs_id)["visibility"] == "private", "the narrowing landed under the review"

    cloud.edit_elsewhere("observations", row_id, visibility="public")
    _edit_measurement(first, length_um=16.0)
    ImageDB.update_image(image_id, notes="private note")
    _measurement(image_id, length=77.0)         # (the repair pass sends a new one, review or not)
    _clear(cloud)
    _push(cloud.client())

    assert cloud.writes("observation_images") == [] and cloud.writes("spore_measurements") == []
    assert _cloud_obs(cloud, obs_id)["visibility"] == "public", "the same edit is not sent again"


@pytest.mark.parametrize("edit, column", [({"spore_data_visibility": "private"}, "spore_data_visibility"),
                                          ({"location_public": 0}, "location_public")])
def test_every_narrowing_reaches_the_cloud_past_an_unrelated_review(two_desktops, tmp_path, edit, column):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="public", notes="old",
                                                 location_public=1)
    cloud.edit_elsewhere("observations", int(_cloud_id(obs_id)), notes="web")
    _desktop_edit(obs_id, notes="desktop", **edit)

    _push(cloud.client())

    row = _cloud_obs(cloud, obs_id)
    assert row["notes"] == "web" and row["visibility"] == "public"
    assert row[column] in ("private", False)
    cloud.edit_elsewhere("observations", int(_cloud_id(obs_id)), **{
        column: "public" if column == "spore_data_visibility" else True})
    _push(cloud.client())
    assert _cloud_obs(cloud, obs_id)[column] in ("public", True), "the same edit is not sent again"


def test_an_edit_whose_narrowing_ended_is_never_sent_again_beside_another(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="public", notes="old",
                                                 location_public=1)
    row_id = int(_cloud_id(obs_id))
    cloud.edit_elsewhere("observations", row_id, notes="web")
    _desktop_edit(obs_id, notes="desktop", location_public=0)
    _push(cloud.client())
    _desktop_edit(obs_id, spore_data_visibility="private")
    _push(cloud.client())
    row = _cloud_obs(cloud, obs_id)
    assert (row["location_public"], row["spore_data_visibility"]) == (False, "private")

    cloud.edit_elsewhere("observations", row_id, location_public=True)       # the phone's own later choice
    _push(cloud.client())
    _push(cloud.client())
    assert _cloud_obs(cloud, obs_id)["location_public"] is True


def test_a_narrowing_read_with_the_children_stops_the_mosaic(two_desktops, tmp_path, monkeypatch):
    """The phone narrows the spore data while this push uploads a photo."""
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    _edit_measurement(first, length_um=14.0, p1_x=9.0)
    real = cloud_sync.run_jobs

    def after_the_phone(client, observation_id, **kwargs):
        cloud.edit_elsewhere("observations", int(_cloud_id(obs_id)), spore_data_visibility="private")
        return real(client, observation_id, **kwargs)

    monkeypatch.setattr(cloud_sync, "run_jobs", after_the_phone)
    _clear(cloud)
    _push(cloud.client())
    assert not [m for m in _mosaic_media(cloud) if m[0] == "PUT"]
    assert "mosaic" in _owed(obs_id)


def test_a_narrowing_made_on_the_phone_is_applied_before_the_jobs(two_desktops, tmp_path):
    from tests.test_sync_s4b_measurements import _edit_measurement

    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    cloud.edit_elsewhere("observations", int(_cloud_id(obs_id)), spore_data_visibility="private")
    _edit_measurement(first, length_um=14.0, p1_x=9.0)
    _clear(cloud)

    _push(cloud.client())

    assert _row("observations", obs_id)["spore_data_visibility"] == "private"
    assert not [m for m in _mosaic_media(cloud) if m[0] == "PUT"], "no atlas is uploaded for private spores"
    assert _mosaics(cloud, obs_id) == []


def test_the_hold_reads_the_cloud_row_not_the_baseline(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud, sharing_scope="private")
    conn = get_connection()
    token = state.set_child_write_guard({"guard": None})
    try:
        cursor = conn.cursor()
        assert cloud_sync.privacy_hold(cursor, obs_id) == "a read of the cloud observation", "no read: held"
        state.note_cloud_row(obs_id, _cloud_obs(cloud, obs_id))
        assert cloud_sync.privacy_hold(cursor, obs_id) is None
        state.note_cloud_row(obs_id, {**_cloud_obs(cloud, obs_id), "visibility": "public"})
        assert "the audience" in cloud_sync.privacy_hold(cursor, obs_id)
        assert "narrowing" in jobs.jobs_held(cursor, obs_id)
    finally:
        state.reset_child_write_guard(token)
        conn.close()


# ── Cover keys ───────────────────────────────────────────────────────────────


def test_the_cover_follows_the_first_photo(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id = _observation()
    first = _image(obs_id, tmp_path, name="a.jpg")
    second = _image(obs_id, tmp_path, name="b.jpg")
    _push(cloud.client())
    keys = {str(r["id"]): r["storage_path"] for r in cloud.rows("observation_images")}
    assert _cloud_obs(cloud, obs_id)["image_key"] == keys[str(_row("images", first)["cloud_id"])]

    ImageDB.delete_image(first)
    _push(cloud.client())
    row = _cloud_obs(cloud, obs_id)
    assert row["image_key"] == keys[str(_row("images", second)["cloud_id"])]
    assert row["thumb_key"] == cloud_sync.media_variant_key(row["image_key"], "thumb")

    _clear(cloud)
    _push(cloud.client())
    assert cloud.writes("observations", "PATCH") == []

    ImageDB.delete_image(second)
    _push(cloud.client())
    row = _cloud_obs(cloud, obs_id)
    assert (row["image_key"], row["thumb_key"]) == (None, None), "no photo is left"


def test_the_recorded_output_names_its_binding(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, _measurements = _measured(tmp_path, cloud)
    conn = get_connection()
    outputs = state.job_outputs(conn.cursor(), obs_id)
    conn.close()
    assert set(outputs) == {"mosaic", "spore_summary"}
    assert {o["account"] for o in outputs.values()} == {USER_ID}
    assert {o["cloud_id"] for o in outputs.values()} == {_cloud_id(obs_id)}
    assert json.dumps(outputs) and _row("observations", obs_id)["mosaic_signature"].partition(":")[2] == f"2:{_mosaics(cloud, obs_id)[0]['storage_key']}"


def test_a_pulled_measurement_owes_the_jobs(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    cloud.edit_elsewhere("spore_measurements", int(_row("spore_measurements", first)["cloud_id"]), length_um=21.0)
    _pull(cloud.client())
    assert _row("spore_measurements", first)["length_um"] == 21.0
    assert {"mosaic", "spore_summary"} == _owed(obs_id)


# ── An atlas larger than the cloud accepts (owner decision 2026-12-25) ───────


def test_an_oversized_mosaic_shows_fewer_spores_and_settles(two_desktops, tmp_path, monkeypatch):
    from utils import cloud_spore_mosaic

    cloud = VersionedCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud, count=9)
    [full] = [dict(m) for m in _mosaics(cloud, obs_id)]
    limit = full["width_px"] * full["height_px"] // 2
    monkeypatch.setattr(cloud_spore_mosaic, "MAX_ATLAS_PIXELS", limit)

    # A new spore: the atlas is rebuilt within the limit. The spores left out
    # were shown before, and are not "impossible to render".
    measurements.append(_measurement(image_id, length=30.0))
    assert _push(cloud.client())["errors"] == []

    [capped] = _mosaics(cloud, obs_id)
    shown = _tile_ids(cloud, capped)
    assert capped["width_px"] * capped["height_px"] <= limit
    assert 1 < len(shown) < len(measurements) and shown < _measurement_cloud_ids(measurements)
    assert _owed(obs_id) == set()
    assert [r["n_spores"] for r in cloud.derived[_SUMMARIES]] == [10], "the summary counts every spore"

    # The same selection is accepted by reads alone.
    _execute("DELETE FROM observation_sync_job_outputs")
    _clear(cloud)
    assert _run_jobs(cloud, obs_id) is not None
    assert _owed(obs_id) == set()
    assert not [m for m in _mosaic_media(cloud) if m[0] in {"PUT", "DELETE"}]


def test_ticking_then_unticking_a_photo_deleted_in_the_cloud_restores_its_spores_without_its_picture(
        two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    old_id = str(_row("images", image_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", int(old_id), deleted_at="2026-10-20T14:27:16+00:00")
    remote = next(r for r in cloud.rows("observation_images") if str(r["id"]) == old_id)
    # What a pull records of a photo removed on the web.
    from utils.cloud_sync_impl.tombstones import _record_remote_image_tombstones
    _record_remote_image_tombstones([remote], local_observation_id=obs_id, cloud_observation_id=_cloud_id(obs_id))
    _push(cloud.client())
    assert _mosaics(cloud, obs_id) == [], "the mosaic went with the deleted photo"

    assert cloud_sync.set_image_cloud_selected(image_id, True)["action"] == "restore_queued"
    cloud_sync.set_image_cloud_selected(image_id, False)
    _clear(cloud)
    assert _push(cloud.client())["errors"] == []

    new_id = str(_row("images", image_id)["cloud_id"])
    assert new_id and new_id != old_id
    restored = next(r for r in cloud.rows("observation_images") if str(r["id"]) == new_id)
    assert not restored.get("storage_path") and not restored.get("deleted_at")
    [mosaic] = _mosaics(cloud, obs_id)
    assert _tile_ids(cloud, mosaic) == _measurement_cloud_ids(measurements)
    assert [m for m in cloud.media_requests if m[0] == "PUT" and "/spore_mosaic" not in m[1]] == []
