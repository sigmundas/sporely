"""R5: regression tests of the Codex challenge's confirmed findings
(plan §11.8, R5 record). In-memory cloud double."""

from __future__ import annotations

import json

import pytest

from database import observation_sync_state as state
from database import schema
from database.models import MeasurementDB, ObservationDB
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _measurement,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r3_jobs import _execute, _measured, _mosaics
from tests.test_sync_r5_create_recovery import _edit, _lost_create
from tests.test_sync_r5_decisions import _committed, _keep, _review
from tests.test_sync_r5_measurement_deletions import (
    DeletingCloud,
    _changed_after_deletion,
    _cloud_measurements,
    _deletes,
    _queue,
)
from tests.test_sync_r5_moved_photo import _decide, _moved, _settle, _web_move
from tests.test_sync_s4_child_ops import _reviews
from utils import cloud_sync
from utils.cloud_sync_impl import resolution
from utils.cloud_sync_impl.resolution import apply_resolution, preset_plan


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a, **_k: None)


def test_a_stop_after_the_move_keeps_an_unchecked_photo_unchecked(two_desktops, tmp_path, monkeypatch):
    cloud, source, target, image_id, _spores = _moved(tmp_path)
    cloud_sync._set_cloud_image_storage_excluded_image_ids(source, {image_id})
    _web_move(cloud, image_id, target)
    _pull(cloud.client())
    detail = cloud_sync.get_conflict_detail(cloud.client(), target)
    real = resolution.carry_cloud_image_storage_intent

    def stop_after_the_commit(*args, keep_source=False):
        if not keep_source:
            raise KeyboardInterrupt
        real(*args, keep_source=True)
    monkeypatch.setattr(resolution, "carry_cloud_image_storage_intent", stop_after_the_commit)
    with pytest.raises(KeyboardInterrupt):
        apply_resolution(target, preset_plan(detail, "merge"))
    assert _row("images", image_id)["observation_id"] == target
    assert not cloud_sync.cloud_image_bytes_desired(target, image_id)


def test_a_photo_moved_away_in_the_cloud_leaves_the_old_public_mosaic_at_once(two_desktops, tmp_path):
    cloud, source, target, image_id, _spores = _moved(tmp_path)
    [old] = [dict(m) for m in _mosaics(cloud, source)]
    _web_move(cloud, image_id, target)
    _pull(cloud.client())
    _push(cloud.client())
    assert _mosaics(cloud, source) == [] and old["storage_key"] not in cloud.objects
    assert _reviews(source), "the choice about the copy here is still open"


def test_a_photo_moved_back_leaves_no_review_behind(two_desktops, tmp_path):
    cloud, source, target, image_id, _spores = _moved(tmp_path, image_type="field")
    _web_move(cloud, image_id, target)
    _pull(cloud.client())
    assert _reviews(target)
    _web_move(cloud, image_id, source)
    _pull(cloud.client())
    assert _reviews(target) == {}


def test_a_queued_deletion_survives_keeping_the_source_copy_first(two_desktops, tmp_path):
    cloud, source, target, image_id, [first, _second] = _moved(tmp_path)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    MeasurementDB.delete_measurement(first)
    _web_move(cloud, image_id, target)
    _pull(cloud.client())
    _decide(cloud, source, "keep_local")
    _push(cloud.client())
    assert len(_queue()) == 1
    _decide(cloud, target, "move_here")
    _settle(cloud)
    assert gone not in _cloud_measurements(cloud) and _queue() == []


@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize("table", ["observation_images", "spore_measurements"])
def test_a_keyed_row_this_create_never_wrote_is_no_baseline(two_desktops, tmp_path, table, version):
    """A restored backup: the row carrying the key is an earlier upload."""
    cloud, obs_id, local_id, row = _lost_create(tmp_path, table)
    stored = next(r for r in cloud.tables[table] if r["id"] == row["id"])
    stored.update({"notes": "earlier"} if table == "observation_images" else {"length_um": 5.0})
    stored["row_version"] = version
    _edit(table, local_id)
    _push(cloud.client())
    assert _reviews(obs_id), "both values are shown"
    values = _row("images" if table == "observation_images" else table, local_id)
    assert (values["notes"] if table == "observation_images" else values["length_um"]) in (
        "edited after the restart", 21.0)


def test_a_file_the_web_replaced_before_the_recovery_is_never_overwritten(two_desktops, tmp_path):
    cloud, _obs_id, _local_id, row = _lost_create(tmp_path, "observation_images")
    stored = next(r for r in cloud.tables["observation_images"] if r["id"] == row["id"])
    stored["storage_path"] = f"{row['storage_path'].rpartition('/')[0]}/replaced.webp"
    cloud.media_requests.clear()
    _push(cloud.client())
    _push(cloud.client())
    assert not [m for m in cloud.media_requests if m[0] == "PUT" and "replaced" in m[1]]


def test_a_keyed_row_never_acknowledged_here_is_not_deleted_unseen(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _image_id, [first, _second] = _measured(tmp_path, cloud)
    gone = str(_row("spore_measurements", first)["cloud_id"])
    _execute("UPDATE spore_measurements SET cloud_id = NULL, length_um = 3.0 WHERE id = ?", (first,))
    _execute("DELETE FROM child_sync_baselines WHERE cloud_id = ?", (gone,))
    MeasurementDB.delete_measurement(first)
    _push(cloud.client())
    assert _deletes(cloud) == [] and f"measurement:{gone}" in _reviews(obs_id)
    # Its choice carries the row shown, for a deletion queued by key only.
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
    apply_resolution(obs_id, preset_plan(detail, "keep_local"))
    assert _push(cloud.client())["errors"] == []
    assert gone not in _cloud_measurements(cloud) and _reviews(obs_id) == {}


def test_a_reviewed_deletion_under_a_removed_photo_ends(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, _second, gone = _changed_after_deletion(tmp_path, cloud)
    [photo] = cloud.tables["observation_images"]
    photo.update(deleted_at="2026-12-22T00:00:00+00:00", row_version=photo["row_version"] + 1)
    _push(cloud.client())
    assert f"measurement:{gone}" not in _reviews(obs_id) and _deletes(cloud) == []
    # The deletion is still the user's: asked again when the photo comes back.
    photo.update(deleted_at=None, row_version=photo["row_version"] + 1)
    _execute("DELETE FROM image_tombstones")
    _push(cloud.client())
    assert _reviews(obs_id) and _deletes(cloud) == [] and len(_queue()) == 1
    # (First the removed photo's collective review; then the measurement's own.)
    _committed(state.clear_review, obs_id)
    _push(cloud.client())
    assert f"measurement:{gone}" in _reviews(obs_id)


def test_a_statistics_review_ends_when_every_spore_is_kept_here(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    for row_id in measurements:
        MeasurementDB.delete_measurement(row_id)
    assert _push(cloud.client())["errors"] == []
    _keep("measurement", _measurement(image_id, length=99.0))
    ObservationDB.update_spore_statistics(obs_id, "Spores: (99.0-)99.0 um, n = 1")
    [stored] = cloud.tables["observations"]
    stored.update(spore_statistics="Spores: web", row_version=stored["row_version"] + 1)
    _review(obs_id, "spore_statistics")
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
    assert detail["derived_statistics"]["status"] == "recompute_from_measurements"
    detail["plan_baseline"]["shown"]["child_keys"] = []     # (the test's keep record is not offered in the app)
    apply_resolution(obs_id, {"items": [], "derived_statistics": "recompute_from_measurements",
                              "baseline": detail["plan_baseline"]})
    assert "spore_statistics" not in _reviews(obs_id) and _row("observations", obs_id)["spore_statistics"] is None


def test_publishing_never_uses_a_text_that_counts_a_kept_spore(two_desktops, tmp_path):
    from types import SimpleNamespace

    from ui.observations_tab import ObservationsTab

    cloud = DeletingCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    _keep("measurement", _measurement(image_id, length=99.0))
    ObservationDB.update_spore_statistics(obs_id, MeasurementDB.format_spore_statistics(
        MeasurementDB.get_measurements_for_observation(obs_id)))
    obs = ObservationDB.get_observation(obs_id)
    assert "99.0" in obs["spore_statistics"]
    tab = SimpleNamespace(_localize_spore_stats_for_publish=lambda text: text or "", window=lambda: None)
    assert "99.0" not in ObservationsTab._publish_spore_stats_text(tab, obs_id, obs)
    MeasurementDB.refresh_kept_spore_statistics()       # (a sync corrected it since ``obs`` was read)
    assert "99.0" not in ObservationsTab._publish_spore_stats_text(tab, obs_id, obs)


def test_a_text_without_a_kept_spore_is_never_touched(two_desktops, tmp_path):
    cloud = DeletingCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    for row_id in measurements:
        MeasurementDB.delete_measurement(row_id)
    bar = MeasurementDB.replace_calibration_measurement(image_id, ((0, 0), (10, 0)), 5.0)
    assert _push(cloud.client())["errors"] == []
    ObservationDB.update_spore_statistics(obs_id, "Spores: from an old book")
    # The bar is gone in the cloud: each choice settles its review.
    cloud.tables["spore_measurements"].clear()
    _execute("UPDATE observations SET synced_at = NULL WHERE id = ?", (obs_id,))
    _pull(cloud.client())
    assert _reviews(obs_id)
    _decide(cloud, obs_id, "keep_local")
    assert _reviews(obs_id) == {} and bar in _committed(state.kept_local_ids, "measurement")
    assert MeasurementDB.refresh_kept_spore_statistics() == []
    assert _row("observations", obs_id)["spore_statistics"] == "Spores: from an old book"


def test_a_folder_with_another_database_is_opened_never_overwritten(qtbot, tmp_path):
    from database.database_tags import DatabaseTerms
    from ui.database_settings_dialog import DatabaseSettingsDialog

    old, other = tmp_path / "old", tmp_path / "other"
    for folder in (old, other):
        folder.mkdir()
        schema.init_database(folder / "mushrooms.db", folder / "reference_values.db")
    import sqlite3
    with sqlite3.connect(other / "mushrooms.db") as conn:
        conn.execute("INSERT INTO observations (date, genus) VALUES ('2026-01-01', 'Mycena')")
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
                     (DatabaseTerms.setting_key("stain"), json.dumps(["Only_in_B"])))
    conn.close()
    settings = schema.SETTINGS_PATH
    before = settings.read_bytes() if settings.exists() else None
    try:
        settings.write_text(json.dumps({"database_path": str(old / "mushrooms.db")}))
        dialog = DatabaseSettingsDialog()
        qtbot.addWidget(dialog)
        dialog.db_path_input.setText(str(other))
        dialog._save_settings()
        assert (old / "mushrooms.db").exists()
        conn = sqlite3.connect(other / "mushrooms.db")
        assert conn.execute("SELECT value FROM settings WHERE key = ?",
                            (DatabaseTerms.setting_key("stain"),)).fetchone() == (json.dumps(["Only_in_B"]),)
        assert conn.execute("SELECT genus FROM observations").fetchall() == [("Mycena",)]
        conn.close()
    finally:
        settings.write_bytes(before) if before is not None else settings.unlink(missing_ok=True)


def test_a_database_without_the_deletion_queue_is_not_migrated(two_desktops):
    assert _committed(state.sync_state_migrated)
    _execute("DROP TABLE measurement_tombstones")
    assert not _committed(state.sync_state_migrated)


# ── The third round, on the fixes above ──────────────────────────────────────

def _live(cloud, live: bool):
    [photo] = cloud.tables["observation_images"]
    photo.update(deleted_at=None if live else "2026-12-22T00:00:00+00:00", row_version=photo["row_version"] + 1)
    for observation in cloud.tables["observations"]:
        observation["updated_at"] = "2099-01-01T00:00:00+00:00"


def test_a_restored_photo_discloses_no_measurement_whose_deletion_is_reviewed(two_desktops, tmp_path):
    from database.models import ImageDB
    from tests.test_cloud_sync_interleavings import _desktop_edit

    cloud = DeletingCloud()
    obs_id, image_id, [first, _second] = _measured(tmp_path, cloud, sharing_scope="private")
    gone = str(_row("spore_measurements", first)["cloud_id"])
    # (Never acknowledged here: a restored backup from before its upload.)
    _execute("UPDATE spore_measurements SET cloud_id = NULL WHERE id = ?", (first,))
    _execute("DELETE FROM child_sync_baselines WHERE cloud_id = ?", (gone,))
    MeasurementDB.delete_measurement(first)
    ImageDB.delete_image(image_id)
    _push(cloud.client())
    [photo] = cloud.tables["observation_images"]
    assert photo["deleted_at"] and gone in _cloud_measurements(cloud) and len(_queue()) == 1
    [observation] = cloud.tables["observations"]

    _live(cloud, True)
    _desktop_edit(obs_id, sharing_scope="public")
    _push(cloud.client())
    assert observation["visibility"] == "private" and gone in _cloud_measurements(cloud)

    _live(cloud, False)
    for _ in range(2):
        _push(cloud.client())
    assert observation["visibility"] == "public", "a photo removed in the cloud holds nothing"


@pytest.mark.parametrize("reviewed", [False, True])
def test_a_scale_bar_deletion_under_a_restored_photo_is_settled(two_desktops, tmp_path, reviewed):
    """``reviewed``: a collective review of the photos is open too."""
    cloud = DeletingCloud()
    obs_id, image_id, measurements = _measured(tmp_path, cloud)
    for row_id in measurements:
        MeasurementDB.delete_measurement(row_id)
    MeasurementDB.replace_calibration_measurement(image_id, ((0, 0), (10, 0)), 5.0)
    assert _push(cloud.client())["errors"] == []
    [bar] = MeasurementDB.get_measurements_for_observation(obs_id)
    MeasurementDB.delete_measurement(bar["id"])
    if reviewed:
        _review(obs_id, "images")
    _live(cloud, False)
    _push(cloud.client())
    assert set(_reviews(obs_id)) == ({"images"} if reviewed else set()), "a removal in the cloud is no conflict"
    _live(cloud, True)
    if reviewed:
        _push(cloud.client())
        assert len(_queue()) == 1, "the photos' review holds the deletion, so the dialog offers it"
        detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id)
        assert detail["has_manual_conflicts"]
        apply_resolution(obs_id, preset_plan(detail, "keep_local"))
    for _ in range(2):
        result = _push(cloud.client())
    assert result["errors"] == [] and _reviews(obs_id) == {} and _queue() == []
    assert str(bar["cloud_id"]) not in _cloud_measurements(cloud)


def _publishing_tab():
    from types import SimpleNamespace

    return SimpleNamespace(_localize_spore_stats_for_publish=lambda text: text or "", window=lambda: SimpleNamespace(
        format_literature_string=lambda stats: f"n = {stats['count']}, max {stats['length_max']}"))


def test_publishing_never_falls_back_to_statistics_read_before_the_keep(two_desktops, tmp_path):
    from ui.observations_tab import ObservationsTab

    obs_id, _image_id, measurements = _measured(tmp_path, DeletingCloud())
    obs, tab = ObservationDB.get_observation(obs_id), _publishing_tab()
    assert not obs["spore_statistics"]
    assert "n = 2" in ObservationsTab._publish_spore_stats_text(tab, obs_id, obs)
    for row_id in measurements:
        _execute("UPDATE spore_measurements SET cloud_id = NULL WHERE id = ?", (row_id,))
        _keep("measurement", row_id)
    assert ObservationsTab._publish_spore_stats_text(tab, obs_id, obs) == ""


def test_a_keep_committed_during_the_read_never_leaves_its_spore_in_the_text(two_desktops, tmp_path):
    """Another app instance keeps the spore while the text is computed: the
    text is the one before or after, and never a text from before the choice
    returned because of the choice."""
    from types import SimpleNamespace

    from database.schema import get_connection

    obs_id, image_id, _measurements = _measured(tmp_path, DeletingCloud())
    extreme = _measurement(image_id, length=99.0)
    ObservationDB.update_spore_statistics(obs_id, None)
    conn = get_connection()
    kept = []

    class Cursor:
        def __init__(self, cursor):
            self._cursor = cursor

        def __getattr__(self, name):
            return getattr(self._cursor, name)

        def execute(self, sql, *args):
            result = self._cursor.execute(sql, *args)
            if kept or "sync_kept_local_photos" not in sql:
                return result
            rows = result.fetchall()
            kept.append(True)
            _keep("measurement", extreme)
            return SimpleNamespace(description=result.description, fetchall=lambda: rows)

    try:
        text = MeasurementDB.outgoing_spore_statistics(Cursor(conn.cursor()), obs_id)
    finally:
        conn.close()
    assert kept and "99.0" not in str(text)


def test_the_database_folder_cannot_be_switched_while_publishing(qtbot, tmp_path, monkeypatch):
    """The publish pumps the event loop, so Settings can be opened meanwhile."""
    from ui import database_settings_dialog
    from ui.observations_tab import ObservationsTab

    old, other = tmp_path / "old", tmp_path / "other"
    for folder in (old, other):
        folder.mkdir()
        schema.init_database(folder / "mushrooms.db", folder / "reference_values.db")
    settings = schema.SETTINGS_PATH
    before = settings.read_bytes() if settings.exists() else None
    told = []
    monkeypatch.setattr(database_settings_dialog.QMessageBox, "information", lambda *args: told.append(args))
    try:
        settings.write_text(json.dumps({"database_path": str(old / "mushrooms.db")}))
        dialog = database_settings_dialog.DatabaseSettingsDialog()
        qtbot.addWidget(dialog)
        seen = []

        class Tab:
            upload_observation_to_artsobs = ObservationsTab.upload_observation_to_artsobs

            def __getattr__(self, _name):       # the publish's first step
                dialog.db_path_input.setText(str(other))
                dialog._save_settings()
                seen.append(schema.get_database_path())
                raise KeyboardInterrupt
        with pytest.raises(KeyboardInterrupt):
            Tab().upload_observation_to_artsobs(1)
        assert seen == [old / "mushrooms.db"] and len(told) == 1
        dialog.db_path_input.setText(str(other))
        dialog._save_settings()
        assert schema.get_database_path() == other / "mushrooms.db"
    finally:
        settings.write_bytes(before) if before is not None else settings.unlink(missing_ok=True)


def test_opening_another_database_tells_the_app_its_tags_changed(qtbot, tmp_path):
    from ui.database_settings_dialog import DatabaseSettingsDialog

    old, other = tmp_path / "old", tmp_path / "other"
    for folder in (old, other):
        folder.mkdir()
        schema.init_database(folder / "mushrooms.db", folder / "reference_values.db")
    settings = schema.SETTINGS_PATH
    before = settings.read_bytes() if settings.exists() else None
    try:
        settings.write_text(json.dumps({"database_path": str(old / "mushrooms.db")}))
        dialog = DatabaseSettingsDialog()
        qtbot.addWidget(dialog)
        dialog.db_path_input.setText(str(other))
        with qtbot.waitSignal(dialog.microscopeTagsChanged, timeout=1000):
            dialog._save_settings()
    finally:
        settings.write_bytes(before) if before is not None else settings.unlink(missing_ok=True)
