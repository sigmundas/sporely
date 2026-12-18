"""S3 of the desktop sync executor redesign: review ids, per-row child review
units and their link re-keying, and ``child_sync_baselines``.

The pre-S3 database is built from the pre-S3 schema, checked in below
(``_PRE_S3_SYNC_DDL``: the B2/D3 sync tables as the build before S3 created
them), on a synthetic profile shaped like a real one: linked observations
with photo and measurement baselines, reviews of fields, ``*``, ``images``
and ``measurements``, an outstanding D3 resolution attempt, an unbound seed.
Fake data only. Every connection enforces foreign keys, as the app's
``get_connection`` does.

Design: docs/plans/active/2026-12-17-desktop-sync-executor-redesign.md §10.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import threading
from pathlib import Path

import pytest

from database import observation_sync_state as state

#: The sync tables of the build before S3 (B2 and D3), as it created them.
_PRE_S3_SYNC_DDL = (
    "ALTER TABLE observations ADD COLUMN sync_edit_seq INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE observations ADD COLUMN sync_link_generation INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE observations ADD COLUMN sync_held INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE observations ADD COLUMN sync_child_pending INTEGER NOT NULL DEFAULT 0",
    """CREATE TABLE observation_sync_baselines (
        cloud_id TEXT PRIMARY KEY,
        observation_id INTEGER REFERENCES observations(id) ON DELETE CASCADE,
        link_generation INTEGER NOT NULL DEFAULT 0,
        revision INTEGER NOT NULL DEFAULT 1,
        snapshot TEXT NOT NULL,
        stored_at TEXT, row_version INTEGER, attempt TEXT)""",
    "CREATE UNIQUE INDEX idx_observation_sync_baselines_observation "
    "ON observation_sync_baselines(observation_id) WHERE observation_id IS NOT NULL",
    """CREATE TABLE observation_sync_intents (
        observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
        unit TEXT NOT NULL, intent_id INTEGER NOT NULL, value TEXT, context TEXT,
        moves INTEGER NOT NULL DEFAULT 0, created_at TEXT, PRIMARY KEY (observation_id, unit))""",
    "CREATE TABLE observation_sync_meta (key TEXT PRIMARY KEY, value TEXT)",
    """CREATE TABLE observation_sync_create_markers (
        observation_id INTEGER PRIMARY KEY REFERENCES observations(id) ON DELETE CASCADE,
        sync_key TEXT NOT NULL, link_generation INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL,
        marker TEXT NOT NULL, created_at TEXT)""",
    """CREATE TABLE observation_sync_reviews (
        observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
        unit TEXT NOT NULL, review_generation INTEGER NOT NULL DEFAULT 1,
        cloud_read INTEGER NOT NULL DEFAULT 1, reasons TEXT, recorded_at TEXT,
        PRIMARY KEY (observation_id, unit))""",
    "INSERT INTO observation_sync_meta (key, value) VALUES ('b2_migration', '2026-12-16T00:00:00+00:00')",
)


def _connect(path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def _base_tables(cursor):
    cursor.execute(
        "CREATE TABLE observations (id INTEGER PRIMARY KEY, cloud_id TEXT, sync_status TEXT, "
        "sync_blocked_reason TEXT, sync_blocked_at TEXT, notes TEXT, genus TEXT)"
    )
    cursor.execute(
        "CREATE TABLE images (id INTEGER PRIMARY KEY, observation_id INTEGER REFERENCES observations(id) "
        "ON DELETE CASCADE, cloud_id TEXT)"
    )
    cursor.execute(
        "CREATE TABLE spore_measurements (id INTEGER PRIMARY KEY, image_id INTEGER REFERENCES images(id) "
        "ON DELETE CASCADE, cloud_id TEXT)"
    )


def _photo(cloud_id, caption):
    return {"id": cloud_id, "notes": caption, "row_version": 3, "gps_latitude": 59.91}


def _measurement(cloud_id, image_id, length):
    return {"id": cloud_id, "image_id": image_id, "length_um": length}


def _snapshot(obs_cloud_id, images, measurements):
    return json.dumps({
        "observation": {"id": obs_cloud_id, "notes": f"cloud {obs_cloud_id}", "row_version": 2},
        "images": images, "measurements": measurements, "schema_version": 2,
    }, sort_keys=True, separators=(",", ":"))


def _pre_s3_profile(tmp_path, *, contested: bool = False):
    """A pre-S3 database: the old reviews table and inline child arrays."""
    path = tmp_path / "profile.db"
    conn = _connect(path)
    cursor = conn.cursor()
    _base_tables(cursor)
    for statement in _PRE_S3_SYNC_DDL:
        cursor.execute(statement)
    cursor.executemany(
        "INSERT INTO observations (id, cloud_id, sync_status, notes, genus) VALUES (?, ?, ?, ?, ?)",
        [(1, "901", "synced", "a", "Amanita"), (2, "902", "conflict", "b", "Boletus"),
         (3, "903", "conflict", "c", "Cortinarius"), (4, None, "dirty", "d", None)],
    )
    cursor.executemany("INSERT INTO images (id, observation_id, cloud_id) VALUES (?, ?, ?)",
                       [(11, 1, "7001"), (12, 1, "7002"), (21, 2, "7003"), (22, 2, None)])
    cursor.executemany("INSERT INTO spore_measurements (id, image_id, cloud_id) VALUES (?, ?, ?)",
                       [(111, 11, "8001"), (112, 11, "8002"), (211, 21, None)])
    baselines = [
        ("901", 1, _snapshot("901", [_photo("7001", "p1"), _photo("7002", "p2")],
                             [_measurement("8001", "7001", 9.5), _measurement("8002", "7001", 10.25)])),
        ("902", 2, _snapshot("902", [_photo("7003", "p3"), {"notes": "no id"}]
                             + ([_photo("7001", "moved")] if contested else []), [])),
        # observation 3: a baseline without child arrays (an older snapshot).
        ("903", 3, json.dumps({"observation": {"id": "903"}})),
        # An unbound seed keeps its arrays inline.
        ("999", None, _snapshot("999", [_photo("7999", "seed")], [])),
    ]
    cursor.executemany(
        "INSERT INTO observation_sync_baselines (cloud_id, observation_id, link_generation, revision, snapshot, "
        "stored_at, row_version) VALUES (?, ?, 0, 1, ?, '2026-12-16T00:00:00+00:00', 2)",
        baselines,
    )
    cursor.executemany(
        "INSERT INTO observation_sync_reviews (observation_id, unit, review_generation, cloud_read, reasons, "
        "recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
        [(2, "notes", 2, 1, None, "2026-12-16T01:00:00+00:00"),
         (2, "images", 1, 1, '["both_changed"]', "2026-12-16T01:00:00+00:00"),
         (2, "measurements", 1, 0, None, "2026-12-16T01:00:00+00:00"),
         (3, "*", 1, 1, None, None)],
    )
    # An outstanding D3 resolution attempt of the old build, guarded by the
    # baseline's revision.
    cursor.execute(
        "UPDATE observation_sync_baselines SET attempt = ? WHERE cloud_id = '902'",
        (json.dumps({
            "mutation_id": "a-1", "state": "waiting", "deliveries": 0, "baseline_revision": 1,
            "explicit_resolution": True, "shown_reviews": {"notes": 1, "images": 1},
            "resolution_snapshot": {"accepted_asymmetry": {"local_only_images": [{"local_id": 22}]}},
            "settle_children": True, "guess_choice": "cloud", "request": {"cloud_id": "902"},
        }),),
    )
    conn.commit()
    conn.close()
    return path


def _dump(path) -> dict:
    conn = _connect(path)
    try:
        tables = [row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        return {
            "schema": sorted(row[0] for row in conn.execute(
                "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL")),
            **{table: sorted(map(repr, conn.execute(f"SELECT * FROM {table}").fetchall())) for table in tables},
        }
    finally:
        conn.close()


def _migrate(path) -> dict:
    conn = _connect(path)
    try:
        counts = state.ensure_observation_sync_state_schema(conn.cursor())
        conn.commit()
        return counts
    finally:
        conn.close()


def test_the_migration_on_a_real_profile_shape(tmp_path):
    path = _pre_s3_profile(tmp_path)
    before = _dump(path)
    counts = _migrate(path)

    assert counts["reviews_rekeyed"] == 4 and counts["reviews_dropped_orphans"] == 0
    assert counts["child_baselines"] == 5, "two photos and two measurements of 901, one photo of 902"
    assert counts["child_elements_skipped"] == 1, "the 902 photo without a cloud id"
    assert counts["resolution_attempts_rewritten"] == 1

    conn = _connect(path)
    conn.row_factory = sqlite3.Row
    reviews = [dict(row) for row in conn.execute(
        "SELECT review_id, observation_id, unit, cloud_read, reasons, recorded_at FROM observation_sync_reviews "
        "ORDER BY review_id")]
    # Every review kept, with a unique, increasing id in (observation, unit) order.
    assert [(r["observation_id"], r["unit"]) for r in reviews] == \
        [(2, "images"), (2, "measurements"), (2, "notes"), (3, "*")]
    assert [r["review_id"] for r in reviews] == sorted({r["review_id"] for r in reviews})
    assert reviews[1]["cloud_read"] == 0, "an unread review stays unread"
    assert json.loads(reviews[0]["reasons"]) == ["both_changed"]
    assert all(r["recorded_at"] for r in reviews), "a NULL recorded_at becomes the migration time"
    assert "review_generation" not in {row[1] for row in conn.execute("PRAGMA table_info(observation_sync_reviews)")}

    # Every child baseline element present once, equal to the old element.
    children = {(row["kind"], row["cloud_id"]): row for row in conn.execute("SELECT * FROM child_sync_baselines")}
    assert set(children) == {("photo", "7001"), ("photo", "7002"), ("measurement", "8001"),
                             ("measurement", "8002"), ("photo", "7003")}
    assert json.loads(children[("photo", "7001")]["snapshot"]) == _photo("7001", "p1")
    assert json.loads(children[("measurement", "8002")]["snapshot"]) == _measurement("8002", "7001", 10.25)
    assert children[("photo", "7001")]["observation_id"] == 1

    # The observation snapshots lose only their arrays; the seed keeps them.
    raw = {row["cloud_id"]: json.loads(row["snapshot"]) for row in conn.execute(
        "SELECT cloud_id, snapshot FROM observation_sync_baselines")}
    assert "images" not in raw["901"] and "measurements" not in raw["901"]
    assert raw["901"]["observation"] == {"id": "901", "notes": "cloud 901", "row_version": 2}
    assert raw["901"][state.CHILD_PARTS_KEY] == ["images", "measurements"]
    assert raw["903"] == {"observation": {"id": "903"}}, "a snapshot without arrays is unchanged"
    assert raw["999"]["images"] == [_photo("7999", "seed")]

    # The loader returns the document the old build stored.
    old_901 = json.loads(_snapshot("901", [_photo("7001", "p1"), _photo("7002", "p2")],
                                   [_measurement("8001", "7001", 9.5), _measurement("8002", "7001", 10.25)]))
    assert json.loads(state.load_baseline(conn.cursor(), "901")) == old_901
    assert json.loads(state.load_baseline(conn.cursor(), "999"))["images"] == [_photo("7999", "seed")]

    # The old resolution attempt is automatic now.
    attempt = state.load_save_attempt(conn.cursor(), 2)
    assert attempt["explicit_resolution"] is False
    assert not {"shown_reviews", "resolution_snapshot", "settle_children", "guess_choice"} & set(attempt), \
        "the resolution's own effects go with its authority"
    assert attempt["mutation_id"] == "a-1" and attempt["request"] == {"cloud_id": "902"}
    # The attempt still settles: its guard is the baseline's revision, which
    # the migration leaves as it was (the document it holds is the same).
    assert attempt["baseline_revision"] == state.baseline_revision(conn.cursor(), 2) == 1
    assert {row["cloud_id"]: row["row_version"] for row in conn.execute(
        "SELECT cloud_id, row_version FROM child_sync_baselines")} == dict.fromkeys(
            ("7001", "7002", "8001", "8002", "7003")), "backfill records no child version (§10.1)"
    conn.close()

    # The other tables are untouched.
    after = _dump(path)
    for table in ("observations", "images", "spore_measurements", "observation_sync_intents",
                  "observation_sync_create_markers"):
        assert after[table] == before[table], table


def test_the_migration_is_idempotent(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _migrate(path)
    once = _dump(path)
    counts = _migrate(path)
    assert _dump(path) == once
    assert "reviews_rekeyed" not in counts and "child_baselines" not in counts


@pytest.mark.parametrize("failing", ["_store_child_parts", "_ensure_child_rekey_triggers"])
def test_a_failure_mid_migration_changes_nothing(tmp_path, monkeypatch, failing):
    path = _pre_s3_profile(tmp_path)
    before = _dump(path)
    calls = {"n": 0}
    real = getattr(state, failing)

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] >= 1 and (failing != "_store_child_parts" or calls["n"] == 2):
            raise RuntimeError("injected")
        return real(*args, **kwargs)

    monkeypatch.setattr(state, failing, flaky)
    conn = _connect(path)
    with pytest.raises(RuntimeError, match="injected"):
        state.ensure_observation_sync_state_schema(conn.cursor())
    conn.rollback()
    conn.close()
    assert _dump(path) == before
    monkeypatch.setattr(state, failing, real)
    _migrate(path)
    assert "review_id" in {row["name"] for row in _rows(path, "PRAGMA table_info(observation_sync_reviews)")}


def _rows(path, sql, params=()):
    conn = _connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(sql, params)]
    finally:
        conn.close()


def test_a_review_of_a_deleted_observation_is_dropped(tmp_path):
    path = _pre_s3_profile(tmp_path)
    conn = sqlite3.connect(path)  # (no foreign keys: an old orphan)
    conn.execute("DELETE FROM observations WHERE id = 3")
    conn.commit()
    conn.close()
    counts = _migrate(path)
    assert counts["reviews_dropped_orphans"] == 1
    assert {r["observation_id"] for r in _rows(path, "SELECT observation_id FROM observation_sync_reviews")} == {2}


# ── The S3 database state, foreign keys enforced ─────────────────────────────

def _fresh(tmp_path) -> sqlite3.Connection:
    conn = _connect(tmp_path / "fresh.db")
    cursor = conn.cursor()
    _base_tables(cursor)
    state.ensure_observation_sync_state_schema(cursor)
    cursor.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (1, '901', 'synced')")
    cursor.executemany("INSERT INTO images (id, observation_id, cloud_id) VALUES (?, 1, ?)",
                       [(11, None), (12, "7002")])
    cursor.execute("INSERT INTO spore_measurements (id, image_id, cloud_id) VALUES (111, 11, NULL)")
    conn.commit()
    return conn


def test_s3_tables_enforce_their_foreign_keys(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    cursor.execute("INSERT INTO observation_sync_reviews (observation_id, unit, recorded_at) VALUES (1, 'photo:7002', 'x')")
    cursor.execute(
        "INSERT INTO child_sync_baselines (kind, cloud_id, observation_id, link_generation, snapshot, stored_at) "
        "VALUES ('photo', '7002', 1, 0, '{}', 'x')")
    with pytest.raises(sqlite3.IntegrityError):
        cursor.execute("INSERT INTO observation_sync_reviews (observation_id, unit, recorded_at) VALUES (99, 'x', 'x')")
    with pytest.raises(sqlite3.IntegrityError):
        cursor.execute(
            "INSERT INTO child_sync_baselines (kind, cloud_id, observation_id, link_generation, snapshot, stored_at) "
            "VALUES ('photo', '7', 99, 0, '{}', 'x')")
    with pytest.raises(sqlite3.IntegrityError):
        cursor.execute(
            "INSERT INTO child_sync_baselines (kind, cloud_id, observation_id, link_generation, snapshot, stored_at) "
            "VALUES ('calibration', '7', 1, 0, '{}', 'x')")
    cursor.execute("DELETE FROM observations WHERE id = 1")
    assert cursor.execute("SELECT COUNT(*) FROM observation_sync_reviews").fetchone()[0] == 0
    assert cursor.execute("SELECT COUNT(*) FROM child_sync_baselines").fetchone()[0] == 0
    conn.close()


def test_review_ids_are_never_reused(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, {"notes"})
    first = state.review_ids(cursor, 1)["notes"]
    state.record_review(cursor, 1, {"notes"})
    assert state.review_ids(cursor, 1)["notes"] == first, "re-classified unchanged: same review"
    state.record_review(cursor, 1, {"notes"}, reasons=["another"])
    second = state.review_ids(cursor, 1)["notes"]
    assert second > first, "a new reason: a new id"
    state.record_review(cursor, 1, {"notes"}, reasons=["another"], unread=True)
    third = state.review_ids(cursor, 1)["notes"]
    assert third > second, "turned unread: a new id"
    state.clear_review(cursor, 1)
    state.record_review(cursor, 1, {"notes"})
    assert state.review_ids(cursor, 1)["notes"] > third, "after a delete, never an old id"
    conn.close()


def test_a_child_review_follows_its_rows_link(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, {state.photo_unit(local_id=11), state.measurement_unit(local_id=111)})
    ids = state.review_ids(cursor, 1)
    cursor.execute("UPDATE images SET cloud_id = '7011' WHERE id = 11")
    cursor.execute("UPDATE spore_measurements SET cloud_id = '8111' WHERE id = 111")
    assert state.review_ids(cursor, 1) == {"photo:7011": ids["photo:local:11"],
                                           "measurement:8111": ids["measurement:local:111"]}
    cursor.execute("UPDATE images SET cloud_id = NULL WHERE id = 11")
    assert state.review_ids(cursor, 1)["photo:local:11"] == ids["photo:local:11"]
    assert state.child_writes_reviewed(cursor, 1), "a per-row review holds the children"
    conn.close()


def test_a_child_baseline_round_trip_and_per_row_protection(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    old_doc = _snapshot("901", [_photo("7001", "old 1"), _photo("7002", "old 2")], [])
    state.write_baseline(cursor, 1, "901", old_doc, 0)
    assert json.loads(state.load_baseline(cursor, "901")) == json.loads(old_doc)
    assert set(state.child_baselines(cursor, 1, "photo")) == {"7001", "7002"}

    new_doc = _snapshot("901", [_photo("7001", "new 1"), _photo("7002", "new 2"), _photo("7003", "new 3")], [])
    kept = state.protected_baseline(new_doc, state.load_baseline(cursor, "901"), {"photo:7002"})
    state.write_baseline(cursor, 1, "901", kept, 0)
    photos = state.child_baselines(cursor, 1, "photo")
    assert photos["7001"]["notes"] == "new 1", "an unreviewed photo moves on"
    assert photos["7002"]["notes"] == "old 2", "the reviewed photo keeps its baseline"
    assert photos["7003"]["notes"] == "new 3"

    # Unlink: no child baseline of the old binding is read again.
    state.forget_cloud_binding(cursor, 1, status="local")
    assert state.child_baselines(cursor, 1, "photo") == {}
    assert cursor.execute("SELECT COUNT(*) FROM child_sync_baselines").fetchone()[0] == 0
    conn.close()


def test_a_relinked_row_reads_no_child_baseline_of_its_old_link(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.write_baseline(cursor, 1, "901", _snapshot("901", [_photo("7001", "x")], []), 0)
    cursor.execute("UPDATE observations SET sync_link_generation = 1 WHERE id = 1")
    assert state.child_baselines(cursor, 1, "photo") == {}
    assert state.load_baseline(cursor, "901") == ""
    conn.close()


def test_portable_export_strips_child_baselines_and_the_archive_lists_them():
    from utils.archive import inventory, portable_export

    assert "child_sync_baselines" in inventory.MAIN_DATABASE_TABLES
    source = Path(portable_export.__file__).read_text()
    assert '"child_sync_baselines"' in source


if __name__ == "__main__":  # pragma: no cover
    sys.exit(pytest.main([__file__]))


# ── Codex S3 round 1 cases ───────────────────────────────────────────────────

def test_contested_child_rows_stay_inline(tmp_path):
    """A child id claimed by two bound snapshots has no single owner: both
    keep their arrays inline (still read by the loader), nothing is lost."""
    path = _pre_s3_profile(tmp_path, contested=True)
    counts = _migrate(path)
    assert counts["child_conflicts"] == 2
    conn = _connect(path)
    try:
        assert {row[0] for row in conn.execute("SELECT DISTINCT observation_id FROM child_sync_baselines")} == set()
        doc_901 = json.loads(state.load_baseline(conn.cursor(), "901"))
        doc_902 = json.loads(state.load_baseline(conn.cursor(), "902"))
        assert [row["id"] for row in doc_901["images"]] == ["7001", "7002"]
        assert [row.get("id") for row in doc_902["images"]] == ["7003", None, "7001"]
    finally:
        conn.close()


def test_first_use_of_an_unmigrated_profile_migrates_whole(tmp_path):
    """The self-healing first use (``backfill=False``) of a pre-S3 database
    runs the whole S3 migration as one unit: never new review ids beside an
    old resolution attempt's authority."""
    path = _pre_s3_profile(tmp_path)
    conn = _connect(path)
    try:
        ids = state.review_ids(conn.cursor(), 2)       # (self-healing)
        conn.commit()
        assert set(ids) == {"images", "measurements", "notes"}
        attempt = state.load_save_attempt(conn.cursor(), 2)
        assert attempt["explicit_resolution"] is False and "shown_reviews" not in attempt
        assert conn.execute("SELECT 1 FROM observation_sync_meta WHERE key = ?",
                            (state.S3_MIGRATION_MARKER,)).fetchone()
    finally:
        conn.close()


def test_a_failed_first_use_leaves_the_old_profile(tmp_path, monkeypatch):
    path = _pre_s3_profile(tmp_path)
    before = _dump(path)
    real = state._ensure_child_rekey_triggers

    def failing(cursor):
        real(cursor)
        raise sqlite3.OperationalError("injected")

    monkeypatch.setattr(state, "_ensure_child_rekey_triggers", failing)
    conn = _connect(path)
    with pytest.raises(sqlite3.OperationalError, match="injected"):
        state.ensure_observation_sync_state_schema(conn.cursor(), backfill=False)
    conn.rollback()
    conn.close()
    assert _dump(path) == before


def test_a_child_review_follows_a_relink_and_a_move(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    cursor.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (2, '902', 'synced')")
    state.record_review(cursor, 1, {"photo:7002"})
    review = state.review_ids(cursor, 1)["photo:7002"]
    cursor.execute("UPDATE images SET cloud_id = '7099' WHERE id = 12")          # A -> B
    assert state.review_ids(cursor, 1) == {"photo:7099": review}
    cursor.execute("UPDATE images SET observation_id = 2, cloud_id = NULL WHERE id = 12")  # moved, unlinked
    assert state.review_ids(cursor, 1) == {}
    assert state.review_ids(cursor, 2) == {"photo:local:12": review}
    cursor.execute("UPDATE images SET observation_id = NULL WHERE id = 12")      # left every observation
    assert state.review_ids(cursor, 2) == {"photo:local:12": review}, "never ended by a link change"
    conn.close()


def test_a_measurement_review_moves_with_its_photo(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    cursor.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (2, '902', 'synced')")
    state.record_review(cursor, 1, {state.measurement_unit(local_id=111)})
    review = state.review_ids(cursor, 1)["measurement:local:111"]
    cursor.execute("UPDATE images SET observation_id = 2 WHERE id = 11")
    assert state.review_ids(cursor, 2) == {"measurement:local:111": review}
    conn.close()


def test_two_reviews_of_one_pair_merge_into_a_new_review(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, {"photo:local:11"}, unread=True)
    state.record_review(cursor, 1, {"photo:7011"})
    before = state.review_ids(cursor, 1)
    cursor.execute("UPDATE images SET cloud_id = '7011' WHERE id = 11")
    after = state.review_ids(cursor, 1)
    assert set(after) == {"photo:7011"}
    assert after["photo:7011"] > max(before.values()), "a new id: neither shown half can end it"
    assert cursor.execute("SELECT cloud_read FROM observation_sync_reviews WHERE unit = 'photo:7011'").fetchone()[0] == 0
    state.record_review(cursor, 1, {"notes"})
    assert state.review_ids(cursor, 1)["notes"] > after["photo:7011"], "the counter moved past the merged id"
    conn.close()


def test_a_narrowing_outcome_keeps_the_review_id(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, {"visibility"}, reasons=["both_changed"])
    review = state.review_ids(cursor, 1)["visibility"]
    state.record_review(cursor, 1, {"visibility"}, reasons=["privacy_narrowing_saved", "intent:1"])
    assert state.review_ids(cursor, 1)["visibility"] == review
    reasons = json.loads(cursor.execute(
        "SELECT reasons FROM observation_sync_reviews WHERE unit = 'visibility'").fetchone()[0])
    assert reasons == ["both_changed", "privacy_narrowing_saved", "intent:1"], "the receipt is recorded beside"
    conn.close()


def test_a_whole_row_review_is_reissued_by_any_local_edit(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, set())
    review = state.review_ids(cursor, 1)["*"]
    state.reissue_covering_reviews(cursor, 1, "notes")
    assert state.review_ids(cursor, 1)["*"] > review
    review = state.review_ids(cursor, 1)["*"]
    state.record_local_child_edit(cursor, 1)
    assert state.review_ids(cursor, 1)["*"] > review, "a child edit reissues reviews covering children"
    conn.close()


def test_a_concurrent_recorder_cannot_revert_an_unread_review(tmp_path):
    """The read-then-rewrite of ``record_review`` holds the write lock."""
    conn = _fresh(tmp_path)
    state.record_review(conn.cursor(), 1, {"notes"})
    conn.commit()
    path = tmp_path / "fresh.db"
    first = sqlite3.connect(path, timeout=5, check_same_thread=False)
    first.execute("PRAGMA foreign_keys = ON")
    state._take_write_lock(first.cursor())        # the first recorder holds the lock
    done = threading.Event()

    def second():
        other = sqlite3.connect(path, timeout=5)
        other.execute("PRAGMA foreign_keys = ON")
        state.record_review(other.cursor(), 1, {"notes"}, reasons=["new"], unread=True)
        other.commit()
        other.close()
        done.set()

    worker = threading.Thread(target=second)
    worker.start()
    assert not done.wait(0.5), "the second recorder waits for the lock"
    state.record_review(first.cursor(), 1, {"notes"})
    first.commit()
    worker.join(10)
    assert done.is_set()
    row = conn.execute("SELECT cloud_read, reasons FROM observation_sync_reviews WHERE unit = 'notes'").fetchone()
    assert row[0] == 0 and json.loads(row[1]) == ["new"]
    first.close()
    conn.close()


def test_an_observation_only_document_keeps_a_reviewed_rows_baseline(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.write_baseline(cursor, 1, "901", _snapshot("901", [_photo("7002", "old")], []), 0)
    kept = state.protected_baseline(json.dumps({"observation": {"id": "901"}}),
                                    state.load_baseline(cursor, "901"), {"photo:7002"})
    state.write_baseline(cursor, 1, "901", kept, 0)
    assert state.child_baselines(cursor, 1, "photo")["7002"]["notes"] == "old"
    conn.close()


def test_a_live_baseline_records_the_bound_local_row(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.write_baseline(cursor, 1, "901", _snapshot("901", [_photo("7002", "x")], []), 0)
    assert cursor.execute("SELECT local_id FROM child_sync_baselines WHERE cloud_id = '7002'").fetchone()[0] == 12
    conn.close()


def test_the_publish_exclusion_repair_leaves_a_reviewed_photo_alone():
    from database import models
    import inspect

    assert "CHILD_REVIEW_SQL" in inspect.getsource(models)
    assert state.covers_children({"photo:7002"}) and state.covers_children({"measurement:local:3"})
    assert not state.covers_children({"notes", "visibility"})


def test_a_resolution_decides_only_the_review_ids_its_comparison_showed(tmp_path):
    from utils.cloud_sync_impl.sync_commit import fresh_review_units

    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, {"notes", "photo:local:11"})
    shown = state.review_ids(cursor, 1)                     # what the comparison read
    state.record_review(cursor, 1, {"notes"}, reasons=["changed again"])
    cursor.execute("UPDATE images SET cloud_id = '7011' WHERE id = 11")
    assert fresh_review_units(cursor, 1, shown) == {"notes"}, \
        "a re-recorded review is fresh; a re-keyed one (same id) is the one shown"
    conn.close()



def test_an_attempt_is_never_read_from_an_unconverted_store(tmp_path):
    path = _pre_s3_profile(tmp_path)
    conn = _connect(path)
    try:
        attempt = state.load_save_attempt(conn.cursor(), 2)
        assert attempt["explicit_resolution"] is False and "shown_reviews" not in attempt
    finally:
        conn.close()


def test_a_new_store_is_marked_migrated_so_its_attempts_are_never_downgraded(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    assert cursor.execute("SELECT 1 FROM observation_sync_meta WHERE key = ?",
                          (state.S3_MIGRATION_MARKER,)).fetchone()
    conn.close()


def test_a_live_write_never_takes_another_observations_child_baseline(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    cursor.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (2, '902', 'synced')")
    state.write_baseline(cursor, 1, "901", _snapshot("901", [_photo("7002", "at 901")], []), 0)
    state.write_baseline(cursor, 2, "902", _snapshot("902", [_photo("7002", "at 902")], []), 0)
    assert state.child_baselines(cursor, 1, "photo")["7002"]["notes"] == "at 901"
    assert json.loads(state.load_baseline(cursor, "902"))["images"][0]["notes"] == "at 902", "kept inline"
    conn.close()


def test_malformed_and_self_duplicated_legacy_arrays_stay_inline(tmp_path):
    path = _pre_s3_profile(tmp_path)
    conn = _connect(path)
    conn.execute("UPDATE observation_sync_baselines SET snapshot = ? WHERE cloud_id = '903'",
                 (json.dumps({"observation": {"id": "903"}, "images": 23, "measurements": []}),))
    conn.execute("UPDATE observation_sync_baselines SET snapshot = ? WHERE cloud_id = '902'",
                 (_snapshot("902", [_photo("7003", "first"), _photo("7003", "second")], []),))
    conn.commit()
    conn.close()
    counts = _migrate(path)
    assert counts["child_conflicts"] == 1
    conn = _connect(path)
    try:
        notes = [row["notes"] for row in json.loads(state.load_baseline(conn.cursor(), "902"))["images"]]
        assert notes == ["first", "second"], "both values kept, inline"
    finally:
        conn.close()


def test_a_moved_photos_measurement_review_never_replaces_one_at_the_destination(tmp_path):
    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    cursor.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (2, '902', 'synced')")
    state.record_review(cursor, 1, {"measurement:local:111"})
    state.record_review(cursor, 2, {"measurement:local:111"})
    before = {obs: state.review_ids(cursor, obs) for obs in (1, 2)}
    cursor.execute("UPDATE OR REPLACE images SET observation_id = 2 WHERE id = 11")
    assert {obs: state.review_ids(cursor, obs) for obs in (1, 2)} == before
    conn.close()


def test_a_replacement_review_with_a_narrowing_receipt_is_still_fresh(tmp_path):
    from utils.cloud_sync_impl import sync_commit

    conn = _fresh(tmp_path)
    cursor = conn.cursor()
    state.record_review(cursor, 1, {"visibility"}, reasons=["both_changed"])
    state.record_review(cursor, 1, {"visibility"}, reasons=["privacy_narrowing_saved"])
    shown = state.review_ids(cursor, 1)
    state.record_review(cursor, 1, {"visibility"}, reasons=["changed_again"], unread=True)
    assert sync_commit.fresh_review_units(cursor, 1, shown) == {"visibility"}
    conn.close()
