"""R5, owner decisions of 2026-12-23 A (the statistics text leaves out what is
kept only on this device) and B (an outdated mosaic is deleted, never rebuilt,
while a photo or measurement is under review). In-memory cloud double."""

from __future__ import annotations

import pytest

from database import observation_sync_state as state
from database.models import ImageDB, MeasurementDB, ObservationDB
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
from tests.test_sync_r3_jobs import (
    _clear,
    _measured,
    _mosaic_media,
    _mosaics,
    _owed,
    _two_photos,
)
from tests.test_sync_s4_child_ops import VersionedCloud
from utils import cloud_sync


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a, **_k: None)


def _committed(function, *args, **kwargs):
    conn = get_connection()
    try:
        result = function(conn.cursor(), *args, **kwargs)
        conn.commit()
        return result
    finally:
        conn.close()


def _keep(kind, local_id):
    _committed(state.record_kept_local, kind, local_id, {"choice": "keep_local"})


def _review(obs_id, unit):
    _committed(state.record_review, obs_id, [unit], reasons=["test"])


def _text(obs_id):
    return _row("observations", obs_id)["spore_statistics"]


# ── A: the statistics text ───────────────────────────────────────────────────

@pytest.mark.parametrize("kept", ["measurement", "photo"])
def test_the_published_text_leaves_out_what_is_kept_only_here(two_desktops, tmp_path, kept):
    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    everything = MeasurementDB.format_spore_statistics(MeasurementDB.get_measurements_for_observation(obs_id))
    extreme_photo = image_id if kept == "measurement" else _image(
        obs_id, tmp_path, image_type="microscope", name="kept.jpg")
    extreme = _measurement(extreme_photo, length=99.0)
    _keep("measurement" if kept == "measurement" else "photo", extreme if kept == "measurement" else extreme_photo)
    # The text an older build left counts it, under its own label.
    with_extreme = MeasurementDB.format_spore_statistics(
        MeasurementDB.get_measurements_for_observation(obs_id), label="Sporer:")
    assert "99.0" in with_extreme
    ObservationDB.update_spore_statistics(obs_id, with_extreme)

    assert _push(cloud.client())["errors"] == []

    [observation] = cloud.tables["observations"]
    assert observation["spore_statistics"] == _text(obs_id) == everything.replace("Spores:", "Sporer:")
    assert MeasurementDB.get_statistics_for_observation(obs_id)["count"] == 3, "shown here in full"
    _clear(cloud)
    assert _push(cloud.client())["errors"] == [] and cloud.writes("observations") == []


def test_the_text_goes_when_every_spore_is_kept_here(two_desktops, tmp_path):
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path, image_type="microscope", name="k.jpg")
    _measurement(image_id)
    ObservationDB.update_spore_statistics(obs_id, "Spores: (1.0-)1.0-1.0(-1.0) um, n = 1")
    _keep("photo", image_id)
    assert MeasurementDB.refresh_kept_spore_statistics() == [obs_id]
    assert _text(obs_id) is None
    assert MeasurementDB.refresh_kept_spore_statistics() == []


def test_a_choice_in_the_dialog_moves_the_text_in_its_own_commit(two_desktops, tmp_path):
    from utils.cloud_sync_impl.resolution import apply_resolution

    cloud = VersionedCloud()
    obs_id, image_id, _measurements = _measured(tmp_path, cloud)
    two = MeasurementDB.format_spore_statistics(MeasurementDB.get_measurements_for_observation(obs_id))
    new = _measurement(image_id, length=99.0)
    three = MeasurementDB.format_spore_statistics(MeasurementDB.get_measurements_for_observation(obs_id))
    ObservationDB.update_spore_statistics(obs_id, three)

    def decide(choice):
        _review(obs_id, f"measurement:local:{new}")
        detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
        if choice == "upload":
            # (A kept row is not offered; the review names it.)
            specs = [{"kind": "measurement", "side": "local_only", "local_id": new, "cloud_id": None}]
        else:
            specs = [s for s in cloud_sync.choice_specs(detail) if s["kind"] == "measurement"]
        apply_resolution(obs_id, {"items": [{**s, "choice": choice} for s in specs],
                                  "derived_statistics": "unchanged", "baseline": detail["plan_baseline"]})

    decide("keep_local")
    assert _text(obs_id) == two
    decide("upload")
    assert _text(obs_id) == three


def test_the_measure_page_stores_the_shared_text(two_desktops, tmp_path):
    from ui.main_window import MainWindow
    from types import SimpleNamespace

    obs_id = _observation()
    image_id = _image(obs_id, tmp_path, image_type="microscope", name="k.jpg")
    _measurement(image_id, length=10.0)
    kept = _measurement(image_id, length=99.0)
    _keep("measurement", kept)
    shown = []
    window = SimpleNamespace(
        current_image_id=image_id, active_observation_id=obs_id, tr=lambda text: text,
        stats_table=SimpleNamespace(update_stats=shown.append),
        format_literature_string=lambda stats: MainWindow.format_literature_string(window, stats),
        _update_observation_spore_statistics=lambda *a: MainWindow._update_observation_spore_statistics(window, *a),
    )
    MainWindow.update_statistics(window)
    assert shown[0]["count"] == 2 and "99.0" not in _text(obs_id) and _text(obs_id).endswith("n = 1")


# ── B: an outdated mosaic under review ───────────────────────────────────────

@pytest.mark.parametrize("unit", ["photo", "measurement", "images", "measurements"])
def test_a_removed_spore_leaves_the_mosaic_while_another_child_is_under_review(two_desktops, tmp_path, unit):
    cloud = VersionedCloud()
    obs_id, image_id, [first, second] = _measured(tmp_path, cloud)
    [old] = [dict(m) for m in _mosaics(cloud, obs_id)]
    photo, other = _row("images", image_id)["cloud_id"], _row("spore_measurements", second)["cloud_id"]
    MeasurementDB.delete_measurement(first)
    _review(obs_id, {"photo": f"photo:{photo}", "measurement": f"measurement:{other}"}.get(unit, unit))
    _clear(cloud)

    _push(cloud.client())

    if unit == "measurements":
        # The review holds the deletion itself; the spore still leaves the atlas.
        assert len(cloud.rows("spore_measurements")) == 2
    assert _mosaics(cloud, obs_id) == [] and old["storage_key"] not in cloud.objects
    assert not [m for m in _mosaic_media(cloud) if m[0] == "PUT"], "nothing is uploaded under a review"
    assert "mosaic" in _owed(obs_id)

    _committed(state.clear_review, obs_id)
    assert _push(cloud.client())["errors"] == []
    [mosaic] = _mosaics(cloud, obs_id)
    assert mosaic["storage_key"] in cloud.objects and _owed(obs_id) == set()


def test_a_valid_mosaic_stays_under_a_review_even_of_a_changed_spore(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    [old] = [dict(m) for m in _mosaics(cloud, obs_id)]
    from tests.test_sync_s4b_measurements import _edit_measurement
    _edit_measurement(first, length_um=14.0)
    _review(obs_id, f"measurement:{_row('spore_measurements', first)['cloud_id']}")
    _clear(cloud)
    _push(cloud.client())
    assert [m["storage_key"] for m in _mosaics(cloud, obs_id)] == [old["storage_key"]]
    assert not [m for m in _mosaic_media(cloud) if m[0] in {"PUT", "DELETE"}]


@pytest.mark.parametrize("unit", ["*", "visibility", "spore_data_visibility"])
def test_a_review_of_the_disclosure_or_the_whole_row_still_holds_the_mosaic(two_desktops, tmp_path, unit):
    cloud = VersionedCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    _review(obs_id, unit)
    _push(cloud.client())
    assert len(_mosaics(cloud, obs_id)) == 1


def test_a_failed_retirement_under_review_is_reported(two_desktops, tmp_path):
    from tests.test_sync_key_observation_identity import _FakeResponse

    cloud = VersionedCloud()
    obs_id, image_id, [first, _second] = _measured(tmp_path, cloud)
    MeasurementDB.delete_measurement(first)
    _review(obs_id, f"photo:{_row('images', image_id)['cloud_id']}")
    cloud.fail_media = lambda method, key: _FakeResponse(403, {}) if method == "DELETE" else None
    result = _push(cloud.client())
    assert any("mosaic could not be updated" in str(error) for error in result["errors"])
    assert len(_mosaics(cloud, obs_id)) == 1
