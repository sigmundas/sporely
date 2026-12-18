"""Sync-integrity package B2: the local sync state and its one guarded commit.

``database/observation_sync_state.py`` and
``utils/cloud_sync_impl/sync_commit.py``, against real SQLite. The races B2
fixes run end to end in ``test_cloud_sync_races.py`` and
``test_cloud_sync_interleavings.py``; these tests check the state itself:
the migration and its backfill, intents written only by user writers, the
guard, review as its own state, the link generation, the shared selectors,
and that production code writes baselines only through the commit.

The intent-spec rules checked here are the local ones (spec §2, §6); the
classification and acknowledgement rules land with C1/C2/D3.
"""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import pytest


from database import observation_sync_state as state
from database import schema
from database.models import ImageDB, ObservationDB, reset_cloud_sync_state
from utils import cloud_sync
from utils.cloud_sync_impl.sync_commit import (
    commit_sync_result,
    install_link,
    read_guard,
)
from tests.test_sync_key_child_identity import _image, _observation, _row, two_desktops  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]


def _conn():
    conn = sqlite3.connect(schema.get_database_path())
    conn.row_factory = sqlite3.Row
    return conn


def _intents(obs_id: int) -> dict[str, dict]:
    with _conn() as conn:
        rows = conn.execute(
            "SELECT unit, intent_id, value, context, moves FROM observation_sync_intents "
            "WHERE observation_id = ? ORDER BY unit",
            (obs_id,),
        ).fetchall()
    return {row["unit"]: dict(row) for row in rows}


def _link(obs_id: int, cloud_id: str = "c-1") -> None:
    guard = read_guard(obs_id)
    assert install_link(
        obs_id, cloud_id, link_generation=guard.link_generation, sync_key=None,
        edit_seq=guard.edit_seq, settle=True,
    )


def _reviews(obs_id: int) -> dict[str, dict]:
    with _conn() as conn:
        rows = conn.execute(
            "SELECT unit, review_id, cloud_read FROM observation_sync_reviews WHERE observation_id = ?",
            (obs_id,),
        ).fetchall()
    return {row["unit"]: dict(row) for row in rows}


# ── Migration and backfill ───────────────────────────────────────────────────

def _legacy_database(path: Path) -> None:
    """A database as B2 finds it: no state columns, snapshots in settings."""
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE observations (
            id INTEGER PRIMARY KEY, date TEXT, notes TEXT, cloud_id TEXT,
            sync_status TEXT, sync_error_code TEXT, sync_error_message TEXT,
            sync_blocked_reason TEXT, sync_blocked_at TEXT, synced_at TEXT
        );
        CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO observations (id, date, notes, cloud_id, sync_status) VALUES
            (1, '2026-01-01', 'clean', '101', 'synced'),
            (2, '2026-01-02', 'edited', '102', 'dirty'),
            (3, '2026-01-03', 'quota', '103', 'blocked'),
            (4, '2026-01-04', 'new', NULL, 'local');
        INSERT INTO settings (key, value) VALUES
            ('sporely_cloud_snapshot_obs_101', '{"observation":{"notes":"clean"}}'),
            ('sporely_cloud_snapshot_obs_102', '{"observation":{"notes":"before"}}'),
            ('sporely_cloud_snapshot_obs_999', '{"observation":{"notes":"orphan"}}'),
            ('unrelated', 'kept');
        """
    )
    conn.commit()
    conn.close()


def test_the_migration_moves_snapshots_and_holds_legacy_dirty_rows(tmp_path):
    path = tmp_path / "legacy.db"
    _legacy_database(path)
    conn = sqlite3.connect(path)
    counts = state.ensure_observation_sync_state_schema(conn.cursor())
    conn.commit()

    assert {k: counts[k] for k in ("baselines", "dropped_snapshots", "held", "reviews")} == \
        {"baselines": 2, "dropped_snapshots": 1, "held": 1, "reviews": 0}
    rows = {r[0]: r[1:] for r in conn.execute(
        "SELECT id, sync_status, sync_held, sync_child_pending, sync_edit_seq, sync_link_generation "
        "FROM observations"
    )}
    assert rows[1] == ("synced", 0, 0, 0, 0), "a clean row starts clean"
    assert rows[2] == ("dirty", 1, 1, 0, 0), "a legacy dirty row is held and child-pending"
    assert rows[3] == ("blocked", 0, 0, 0, 0), "the quota block is kept"
    assert rows[4] == ("local", 0, 0, 0, 0), "an unlinked row is the create path's"
    baselines = dict(conn.execute("SELECT observation_id, snapshot FROM observation_sync_baselines"))
    assert json.loads(baselines[2])["observation"]["notes"] == "before"
    assert set(baselines) == {1, 2}
    assert [r[0] for r in conn.execute("SELECT key FROM settings")] == ["unrelated"]
    conn.close()


def test_the_migration_runs_once_and_round_trips(tmp_path):
    path = tmp_path / "legacy.db"
    _legacy_database(path)
    conn = sqlite3.connect(path)
    state.ensure_observation_sync_state_schema(conn.cursor())
    conn.commit()
    # Work recorded after the migration survives a second run untouched.
    conn.execute("UPDATE observations SET sync_held = 0, sync_child_pending = 0 WHERE id = 2")
    conn.execute(
        "INSERT INTO settings (key, value) VALUES ('sporely_cloud_snapshot_obs_101', 'late')"
    )
    conn.commit()

    again = state.ensure_observation_sync_state_schema(conn.cursor())
    conn.commit()

    assert again == {"baselines": 0, "dropped_snapshots": 0, "held": 0, "reviews": 0}
    assert conn.execute("SELECT sync_held FROM observations WHERE id = 2").fetchone()[0] == 0
    snapshot = conn.execute("SELECT snapshot FROM observation_sync_baselines WHERE observation_id = 1").fetchone()[0]
    assert json.loads(snapshot)["observation"]["notes"] == "clean"
    conn.close()


def test_init_database_migrates_a_legacy_file(tmp_path, monkeypatch):
    db_path = tmp_path / "app.db"
    _legacy_database(db_path)
    schema.init_database(db_path, tmp_path / "ref.db", run_model_backfills=False)
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT sync_held FROM observations WHERE id = 2").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_baselines").fetchone()[0] == 2
    conn.close()


# ── Intents: written by user writers only ────────────────────────────────────

def test_a_user_edit_writes_one_intent_per_unit_and_a_new_revision(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)
    before = read_guard(obs_id).edit_seq

    ObservationDB.update_observation(obs_id, notes="b", gps_latitude=60.1, gps_longitude=10.2)

    intents = _intents(obs_id)
    assert set(intents) == {"notes", "point"}
    assert read_guard(obs_id).edit_seq == before + 1
    assert json.loads(intents["notes"]["value"]) == {"notes": "b"}
    assert intents["point"]["moves"] == 1
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_a_dependent_records_the_dependency_it_was_decided_for(two_desktops):
    obs_id = _observation(genus="Amanita", species="muscaria")
    _link(obs_id)

    ObservationDB.update_observation(obs_id, red_list_category="VU")

    context = json.loads(_intents(obs_id)["assessment"]["context"])
    assert context["identity"]["genus"] == "Amanita"
    assert context["identity"]["species"] == "muscaria"


def test_a_newer_edit_supersedes_the_live_intent(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)
    ObservationDB.update_observation(obs_id, notes="b")
    first = _intents(obs_id)["notes"]["intent_id"]

    ObservationDB.update_observation(obs_id, notes="c")

    intent = _intents(obs_id)["notes"]
    assert intent["intent_id"] > first
    assert json.loads(intent["value"]) == {"notes": "c"}


def test_a_time_of_day_edit_and_a_no_op_write_record_nothing(two_desktops):
    obs_id = _observation(date="2026-12-14 15:20:00")
    _link(obs_id)
    before = read_guard(obs_id).edit_seq

    ObservationDB.update_observation(obs_id, date="2026-12-14 09:00:00")
    ObservationDB.update_observation(obs_id, notes=None)

    assert _intents(obs_id) == {}
    assert read_guard(obs_id).edit_seq == before
    assert _row("observations", obs_id)["sync_status"] == "synced"


def test_region_is_preserve_only_and_never_an_intent(two_desktops):
    obs_id = _observation()
    _link(obs_id)

    ObservationDB.update_observation(obs_id, region_id="r-1")

    assert _intents(obs_id) == {}


def test_a_sync_owned_apply_writes_no_intent_and_no_revision(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)
    guard = read_guard(obs_id)

    assert commit_sync_result(guard, apply=lambda cursor: ObservationDB.apply_sync_owned_observation_values(
        cursor, obs_id, notes="from cloud",
    ))

    assert _row("observations", obs_id)["notes"] == "from cloud"
    assert _intents(obs_id) == {}
    assert read_guard(obs_id).edit_seq == guard.edit_seq


def test_a_child_edit_is_a_revision_and_child_pending_not_an_intent(two_desktops, tmp_path):
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path)
    _link(obs_id)
    before = read_guard(obs_id).edit_seq

    ImageDB.update_image(image_id, notes="edited")

    assert read_guard(obs_id).edit_seq == before + 1
    assert _row("observations", obs_id)["sync_child_pending"] >= 1
    assert _intents(obs_id) == {}
    # The materializer's write of the same column is the sync's.
    ImageDB.update_image(image_id, notes="from cloud", sync_owned=True)
    assert read_guard(obs_id).edit_seq == before + 1


# ── The guard ────────────────────────────────────────────────────────────────

def test_a_commit_derived_from_a_read_before_an_edit_is_refused_and_holds(two_desktops):
    """Intent spec: a read that started before an edit never consumes it."""
    obs_id = _observation(notes="a")
    _link(obs_id)
    ObservationDB.update_observation(obs_id, notes="b")
    guard = read_guard(obs_id)                     # the sync reads here
    ObservationDB.update_observation(obs_id, notes="c")   # then the user edits

    result = commit_sync_result(
        guard, baseline='{"observation":{"notes":"b"}}', settle=True,
        apply=lambda cursor: ObservationDB.apply_sync_owned_observation_values(cursor, obs_id, notes="cloud"),
    )

    assert not result and result.reason == "edit_seq"
    row = _row("observations", obs_id)
    assert row["notes"] == "c", "the apply was refused"
    assert row["sync_held"] == 1 and row["sync_status"] == "dirty"
    assert "notes" in _intents(obs_id), "the newer intent is not consumed"
    assert cloud_sync._load_cloud_observation_snapshot("c-1") == "", "no baseline from the stale read"


def test_a_settling_commit_retires_the_intents_it_read(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)
    ObservationDB.update_observation(obs_id, notes="b")

    assert commit_sync_result(read_guard(obs_id), baseline='{"observation":{"notes":"b"}}', settle=True)

    assert _intents(obs_id) == {}
    assert _row("observations", obs_id)["sync_status"] == "synced"
    assert json.loads(cloud_sync._load_cloud_observation_snapshot("c-1"))["observation"]["notes"] == "b"


def test_an_unlink_refuses_every_later_commit_of_the_old_binding(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)
    guard = read_guard(obs_id)

    cloud_sync.unlink_local_observation_from_cloud(obs_id)

    result = commit_sync_result(guard, baseline="{}", settle=True, hold=True)
    assert not result and result.reason == "link_generation"
    row = _row("observations", obs_id)
    assert row["cloud_id"] is None and row["sync_held"] == 0
    relink = install_link(
        obs_id, "c-1", link_generation=guard.link_generation, sync_key=None, edit_seq=guard.edit_seq,
    )
    assert not relink, "a POST answer for the old binding cannot put the link back"


def test_a_link_installs_beside_a_concurrent_edit_and_the_edit_stays_pending(two_desktops):
    obs_id = _observation(notes="a")
    guard = read_guard(obs_id)
    ObservationDB.update_observation(obs_id, notes="b")   # unlinked: no intent, a revision

    result = install_link(
        obs_id, "c-9", link_generation=guard.link_generation, sync_key=None,
        edit_seq=guard.edit_seq, baseline='{"observation":{"notes":"a"}}', settle=True,
    )

    assert result.committed
    row = _row("observations", obs_id)
    assert row["cloud_id"] == "c-9"
    assert row["sync_status"] == "dirty", "the newer edit stays pending"
    assert json.loads(cloud_sync._load_cloud_observation_snapshot("c-9"))["observation"]["notes"] == "a"


def test_a_link_for_another_sync_key_is_refused(two_desktops):
    obs_id = _observation()
    guard = read_guard(obs_id)

    result = install_link(
        obs_id, "c-9", link_generation=guard.link_generation, sync_key="not-this-row",
        edit_seq=guard.edit_seq,
    )

    assert not result and _row("observations", obs_id)["cloud_id"] is None


def test_an_account_reset_clears_the_whole_old_binding(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)
    ObservationDB.update_observation(obs_id, notes="b")
    cloud_sync._record_observation_review(obs_id, {"notes"})
    generation = read_guard(obs_id).link_generation

    reset_cloud_sync_state()

    row = _row("observations", obs_id)
    assert row["cloud_id"] is None and row["sync_status"] == "dirty"
    assert row["sync_link_generation"] == generation + 1
    assert _intents(obs_id) == {} and _reviews(obs_id) == {}
    with _conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM observation_sync_baselines").fetchone()[0] == 0


# ── Review is its own state (audit D7, deletion item 3) ──────────────────────

def test_an_ordinary_edit_never_dismisses_a_review(two_desktops):
    obs_id = _observation(notes="a", habitat="h")
    _link(obs_id)
    cloud_sync._record_observation_review(obs_id, {"notes"})
    first_id = _reviews(obs_id)["notes"]["review_id"]

    ObservationDB.update_observation(obs_id, habitat="edited")
    assert _reviews(obs_id)["notes"]["review_id"] == first_id, "an edit of another unit keeps the review's id"
    ObservationDB.update_observation(obs_id, notes="edited")

    reviews = _reviews(obs_id)
    assert set(reviews) == {"notes"}
    assert reviews["notes"]["review_id"] > first_id, "an edit under review re-records it under a new id"
    assert reviews["notes"]["cloud_read"] == 0, "a dialog opened before the edit cannot resolve it"
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_only_a_converged_classification_ends_a_review(two_desktops):
    obs_id = _observation()
    _link(obs_id)
    cloud_sync._record_observation_review(obs_id, {"notes"})

    assert commit_sync_result(read_guard(obs_id), settle=True)      # leaves the review
    assert cloud_sync._observation_under_review(obs_id)
    assert _row("observations", obs_id)["sync_status"] == "dirty"

    # An automatic commit never ends a review (the review rule) ...
    assert commit_sync_result(read_guard(obs_id), settle=True, review=frozenset())
    assert cloud_sync._observation_under_review(obs_id)
    # ... only the acknowledgement of a user's resolution does.
    with cloud_sync.resolution_scope(obs_id):
        assert commit_sync_result(read_guard(obs_id), settle=True, review=frozenset())
    assert not cloud_sync._observation_under_review(obs_id)
    assert _row("observations", obs_id)["sync_status"] == "synced"


def test_review_child_pending_and_blocked_are_separately_selectable(two_desktops, tmp_path):
    reviewed = _observation()
    _link(reviewed, "c-1")
    cloud_sync._record_observation_review(reviewed)
    media = _observation()
    _image(media, tmp_path)
    _link(media, "c-2")
    cloud_sync.mark_observation_child_pending(media)
    blocked = _observation()
    _link(blocked, "c-3")
    cloud_sync._set_observation_privacy_blocked(blocked, "privacy slot limit")
    clean = _observation()
    _link(clean, "c-4")

    with _conn() as conn:
        cursor = conn.cursor()
        assert state.select_observation_ids(cursor, "review") == [reviewed]
        assert state.select_observation_ids(cursor, "child_pending") == [media]
        assert state.select_observation_ids(cursor, "blocked") == [blocked]
        assert set(state.select_observation_ids(cursor, "pending")) == {reviewed, media}


# ── Production writes baselines only through the commit (deletion item 4) ────

def _production_sources():
    for root in ("utils", "database", "ui"):
        for path in (ROOT / root).rglob("*.py"):
            if "__pycache__" not in path.parts:
                yield path


def test_production_never_stores_a_baseline_outside_the_guarded_commit():
    offenders = []
    for path in _production_sources():
        text = path.read_text(encoding="utf-8")
        rel = path.relative_to(ROOT)
        if str(rel) != "utils/cloud_sync_impl/baseline.py" and re.search(
            r"(?<!def )_store_cloud_observation_snapshot\(", text,
        ):
            offenders.append(f"{rel}: _store_cloud_observation_snapshot")
        for match in re.finditer(r"(?<!def )(?<!``)_store_(?:remote|post_push)_snapshot\(", text):
            depth, end = 0, match.end() - 1
            for end in range(match.end() - 1, len(text)):
                depth += {"(": 1, ")": -1}.get(text[end], 0)
                if depth == 0:
                    break
            call = text[match.start():end + 1]
            if "commit=" not in call and "**kwargs" not in call:
                line = text.count("\n", 0, match.start()) + 1
                offenders.append(f"{rel}:{line}")
    assert offenders == [], offenders


# D3's save scheduler may not import the facade, so the facade hands it the
# apply as a pure forwarder (bottom of utils/cloud_sync.py). The forwarder
# passes the caller's keywords through; its one caller is checked below.
_FACADE_HOOK_FORWARDER = "apply_remote_fields=lambda *args, **kwargs: _apply_remote_observation_fields(*args, **kwargs)"


def test_production_sync_applies_run_inside_the_guarded_commit():
    text = (ROOT / "utils" / "cloud_sync.py").read_text(encoding="utf-8")
    assert text.count(_FACADE_HOOK_FORWARDER) <= 1
    forwarder = text.find(_FACADE_HOOK_FORWARDER)
    forwarded_call = forwarder + _FACADE_HOOK_FORWARDER.index("_apply_remote_observation_fields(") \
        if forwarder >= 0 else -1
    calls = [m.start() for m in re.finditer(r"(?<!def )_apply_remote_observation_fields\(", text)]
    for start in calls:
        snippet = text[start:start + 300]
        if "cursor=own" in snippet:
            continue                         # the test-only unguarded wrapper
        if start == forwarded_call:
            continue                         # the D3 hook forwarder, checked at its caller
        assert "cursor=cursor" in snippet, text[start - 200:start + 200]
    # The forwarder's caller: the acknowledgement applies inside its commit.
    save_push = (ROOT / "utils" / "cloud_sync_impl" / "observation_save_push.py").read_text(encoding="utf-8")
    hook_calls = [m.start() for m in re.finditer(r"(?<!def )_apply_remote_observation_fields\(", save_push)]
    assert hook_calls, "the save scheduler's apply moved: update this scan"
    for start in hook_calls:
        assert "cursor=cursor" in save_push[start:start + 300], save_push[start - 200:start + 200]


# ── The one-time repair script ───────────────────────────────────────────────

def test_the_repair_script_turns_a_lost_edit_into_pending_work(two_desktops):
    from tools import sync_b2_repair
    from tests.test_cloud_sync_interleavings import InterleavingCloud
    from tests.test_sync_key_child_identity import _push, _set

    cloud = InterleavingCloud()
    lost = _observation(notes="first", habitat="first")
    legacy = _observation(notes="first")
    assert _push(cloud.client())["errors"] == []
    # A row stamped synced over an edit made while a push ran (audit D3)...
    _set("observations", lost, habitat="edited during the push")
    # ...and a legacy dirty row the migration held.
    _set("observations", legacy, notes="legacy edit", sync_held=1, sync_status="dirty")

    with _conn() as conn:
        report = sync_b2_repair.survey(conn)
    assert report["clean_differs"] == [{"id": lost, "units": ["habitat"]}]
    assert report["held"] == [{"id": legacy, "units": ["notes"], "has_intents": []}]
    assert _row("observations", lost)["sync_status"] == "synced", "a dry run writes nothing"

    with _conn() as conn:
        counts = sync_b2_repair.apply(conn, sync_b2_repair.survey(conn))

    assert counts == {"intents_rows": 2, "held": 1, "settings_deleted": 0}
    assert set(_intents(lost)) == {"habitat"} and set(_intents(legacy)) == {"notes"}
    assert _row("observations", lost)["sync_status"] == "dirty"
    # The next ordinary sync sends the recovered edit.
    _push(cloud.client(), images=False)
    [remote] = [r for r in cloud.rows("observations") if str(r["id"]) == str(_row("observations", lost)["cloud_id"])]
    assert remote["habitat"] == "edited during the push"
    assert _row("observations", lost)["sync_status"] == "synced"


def test_the_main_window_selectors_use_the_shared_states(two_desktops, tmp_path):
    from ui.main_window import MainWindow

    reviewed = _observation()
    _link(reviewed, "c-1")
    cloud_sync._record_observation_review(reviewed)

    assert MainWindow._cloud_sync_review_observation_ids(_SelectorHost()) == [reviewed]
    assert MainWindow._cloud_sync_child_pending_observation_ids(_SelectorHost()) == []
    assert reviewed in MainWindow._cloud_sync_pending_observation_ids(_SelectorHost())


class _SelectorHost:
    def _cloud_sync_observation_ids(self, state):
        from ui.main_window import MainWindow

        return MainWindow._cloud_sync_observation_ids(self, state)


def test_an_editor_left_open_across_a_pull_puts_its_edit_under_review(two_desktops):
    """Intent spec §2: a unit written from a shown value the row no longer
    holds is under review, not read, and its context is what the editor
    showed. (Wiring ``shown`` from the editors is C1/C2's.)"""
    obs_id = _observation(genus="Amanita", species="muscaria", notes="a")
    _link(obs_id)
    shown = dict(_row("observations", obs_id))
    guard = read_guard(obs_id)
    assert commit_sync_result(guard, apply=lambda cursor: ObservationDB.apply_sync_owned_observation_values(
        cursor, obs_id, genus="Boletus", species="edulis",          # a pull lands meanwhile
    ))

    ObservationDB.update_observation(obs_id, red_list_category="VU", shown=shown)

    reviews = _reviews(obs_id)
    assert set(reviews) == {"assessment"} and reviews["assessment"]["cloud_read"] == 0
    context = json.loads(_intents(obs_id)["assessment"]["context"])
    assert context["identity"]["genus"] == "Amanita", "decided for the taxon the editor showed"


def test_an_editor_that_showed_the_current_row_records_no_review(two_desktops):
    obs_id = _observation(notes="a")
    _link(obs_id)

    ObservationDB.update_observation(obs_id, notes="b", shown=dict(_row("observations", obs_id)))

    assert _reviews(obs_id) == {}


def test_raw_child_writers_record_a_user_edit(two_desktops, tmp_path):
    """Audit §9 B2 / D0 §13.5: the capture-time fill, the geometry rewrite of
    a crop or resample and the calibration clearing are the user's edits."""
    from database.models import ImageDB as _ImageDB, MeasurementDB as _MeasurementDB

    obs_id = _observation()
    image_id = _image(obs_id, tmp_path, objective_name="obj-x")
    _link(obs_id)
    with _conn() as conn:
        conn.execute("UPDATE images SET captured_at = NULL WHERE id = ?", (image_id,))
    start = read_guard(obs_id).edit_seq

    _ImageDB.set_image_captured_at(image_id, "2026-12-01 10:00:00")
    assert read_guard(obs_id).edit_seq == start + 1
    _ImageDB.set_image_captured_at(image_id, "2026-12-02 10:00:00")   # already set: no change
    assert read_guard(obs_id).edit_seq == start + 1

    _MeasurementDB._transform_measurement_geometry(image_id, lambda x: x * 2, lambda y: y * 2)
    assert read_guard(obs_id).edit_seq == start + 2

    from database.models import CalibrationDB

    CalibrationDB.clear_objective_usage("obj-x")
    assert read_guard(obs_id).edit_seq == start + 3
    assert _row("observations", obs_id)["sync_child_pending"] >= 1


def test_an_interrupted_migration_rolls_back_whole_and_reruns(tmp_path, monkeypatch):
    path = tmp_path / "legacy.db"
    _legacy_database(path)
    conn = sqlite3.connect(path)
    real = state.ensure_observation_sync_state_schema

    calls = {"n": 0}
    original_execute = sqlite3.Cursor.execute

    class Boom(Exception):
        pass

    class FailingCursor(sqlite3.Cursor):
        def execute(self, sql, *args):
            if "INSERT OR REPLACE INTO observation_sync_baselines" in sql:
                calls["n"] += 1
                raise Boom()
            return original_execute(self, sql, *args)

    with pytest.raises(Boom):
        real(conn.cursor(FailingCursor))
    conn.rollback()
    columns = {row[1] for row in conn.execute("PRAGMA table_info(observations)")}
    assert "sync_edit_seq" not in columns, "no half-added column survives"
    assert conn.execute("SELECT COUNT(*) FROM settings WHERE key LIKE 'sporely_cloud_snapshot_obs_%'").fetchone()[0] == 3

    counts = real(conn.cursor())
    conn.commit()
    assert counts["baselines"] == 2
    conn.close()


def test_a_legacy_review_marker_becomes_a_review(tmp_path):
    path = tmp_path / "legacy.db"
    _legacy_database(path)
    conn = sqlite3.connect(path)
    conn.execute("UPDATE observations SET sync_blocked_reason = 'conflict_review_pending' WHERE id = 2")
    conn.commit()

    counts = state.ensure_observation_sync_state_schema(conn.cursor())
    conn.commit()

    assert counts["reviews"] == 1
    assert state.review_units(conn.cursor(), 2) == {state.WHOLE_ROW_REVIEW}
    assert conn.execute("SELECT sync_blocked_reason FROM observations WHERE id = 2").fetchone()[0] is None
    conn.close()


def test_the_repair_dry_run_never_writes_the_profile(two_desktops, capsys):
    from tools import sync_b2_repair

    with _conn() as conn:
        conn.execute("INSERT INTO settings (key, value) VALUES ('sporely_cloud_snapshot_obs_x', '{}')")
    before = Path(schema.get_database_path()).read_bytes()

    assert sync_b2_repair.main([]) == 0

    assert Path(schema.get_database_path()).read_bytes() == before
    assert "dry run" in capsys.readouterr().out


def test_a_compound_edit_binds_the_dependent_to_the_new_dependency(two_desktops):
    obs_id = _observation(genus="Amanita", species="muscaria")
    _link(obs_id)

    ObservationDB.update_observation(obs_id, genus="Boletus", species="edulis", red_list_category="LC")

    context = json.loads(_intents(obs_id)["assessment"]["context"])
    assert (context["identity"]["genus"], context["identity"]["species"]) == ("Boletus", "edulis")


def test_two_sync_results_from_one_read_never_both_commit(two_desktops):
    """D0 §13.7: a second result read before the first committed is refused."""
    obs_id = _observation()
    _link(obs_id)
    guard = read_guard(obs_id)

    assert commit_sync_result(guard, baseline='{"observation":{"notes":"first"}}', review={"notes"})
    late = commit_sync_result(guard, baseline='{"observation":{"notes":"older"}}', review=frozenset())

    assert not late and late.reason == "baseline_revision"
    assert json.loads(cloud_sync._load_cloud_observation_snapshot("c-1"))["observation"]["notes"] == "first"
    assert cloud_sync._observation_under_review(obs_id)


def test_a_child_mark_made_during_a_push_survives_its_settle(two_desktops):
    obs_id = _observation()
    _link(obs_id)
    cloud_sync.mark_observation_child_pending(obs_id)
    guard = read_guard(obs_id)                 # the push reads one pending mark
    cloud_sync.mark_observation_child_pending(obs_id)   # the push marks more work

    assert commit_sync_result(guard, settle=True, settle_children=True)

    assert _row("observations", obs_id)["sync_child_pending"] >= 1
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_a_settle_keeps_the_intents_of_units_it_did_not_send(two_desktops):
    obs_id = _observation()
    _link(obs_id)
    ObservationDB.update_observation(obs_id, ai_selected_service="artsorakel", notes="n")

    assert commit_sync_result(read_guard(obs_id), settle=True, keep_intent_units={"ai_selection"})

    assert set(_intents(obs_id)) == {"ai_selection"}
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_a_no_baseline_pull_never_overwrites_a_unit_with_a_live_intent(two_desktops):
    from tests.test_cloud_sync_interleavings import InterleavingCloud, _pull
    from tests.test_sync_key_child_identity import _push

    cloud = InterleavingCloud()
    obs_id = _observation(notes="first", habitat="first")
    assert _push(cloud.client())["errors"] == []
    cloud_id = _row("observations", obs_id)["cloud_id"]
    cloud_sync._clear_cloud_observation_snapshot(cloud_id)        # no baseline
    ObservationDB.update_observation(obs_id, notes="desktop")       # a live intent
    cloud.edit_elsewhere("observations", int(cloud_id), notes="web", habitat="web habitat")

    _pull(cloud.client(), full=True)

    row = _row("observations", obs_id)
    assert row["notes"] == "desktop", "the unsent edit is kept"
    assert row["habitat"] == "web habitat", "the other units apply"
    assert "notes" in _intents(obs_id) and row["sync_status"] == "dirty"


def test_an_account_reset_during_a_pull_lets_nothing_of_the_old_account_land(two_desktops):
    from tests.test_cloud_sync_interleavings import InterleavingCloud, _pull
    from tests.test_sync_key_child_identity import _push

    cloud = InterleavingCloud()
    kept = _observation(notes="kept")
    assert _push(cloud.client())["errors"] == []
    gone = _observation(notes="pulled back")
    assert _push(cloud.client())["errors"] == []
    gone_cloud_id = _row("observations", gone)["cloud_id"]
    with _conn() as conn:
        conn.execute("DELETE FROM observations WHERE id = ?", (gone,))   # a cloud-only row now
    cloud.edit_elsewhere("observations", int(_row("observations", kept)["cloud_id"]), notes="web")
    cloud.at("after", "GET", "observation_images", reset_cloud_sync_state)

    _pull(cloud.client(), full=True)

    assert cloud.fired == ["after GET observation_images"]
    with _conn() as conn:
        rows = conn.execute("SELECT id, cloud_id, notes FROM observations").fetchall()
    assert [(r["id"], r["cloud_id"], r["notes"]) for r in rows] == [(kept, None, "kept")], (
        "no old-account row was imported, re-linked or applied after the reset"
    )
    assert not any(str(r["cloud_id"]) == str(gone_cloud_id) for r in rows)


def test_a_sync_child_write_is_skipped_once_the_observation_moved(two_desktops, tmp_path):
    """D0 §13.4: a materialized child value never lands over a user edit or
    an unlink made while the sync ran."""
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path)
    _link(obs_id)
    token = state.set_child_write_guard({"guard": read_guard(obs_id)})
    try:
        ImageDB.update_image(image_id, notes="user edit")                 # the user, meanwhile
        ImageDB.update_image(image_id, notes="from cloud", sync_owned=True)
        assert _row("images", image_id)["notes"] == "user edit"
        cloud_sync.unlink_local_observation_from_cloud(obs_id)
        assert not cloud_sync._reconcile_local_image_cloud_id(image_id, "c-img")
        assert _row("images", image_id)["cloud_id"] is None, "no link for the old binding"
    finally:
        state.reset_child_write_guard(token)
