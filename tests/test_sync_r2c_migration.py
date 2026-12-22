"""R2c: the per-row records' schema and one-time conversion (redesign §10.5).

The start states are synthetic profiles (fake data): the ``c46cee9`` (main)
shape of ``test_sync_s3_migration`` (old reviews table, inline child arrays)
and the R2a branch shape (that profile migrated through S4). Every
connection enforces foreign keys, as the app's ``get_connection`` does.
"""

from __future__ import annotations

import json
import sqlite3

import pytest

from database import observation_sync_state as state
from tests.test_sync_s3_migration import _connect, _dump, _migrate, _pre_s3_profile

_KEPT_TABLES = ("sync_kept_local_photos", "sync_kept_local_measurements")


def _entry(kind, local_id, accepted_at):
    return {"side": "local_only", "kind": kind, "local_id": local_id, "cloud_id": None,
            "fingerprint": {"notes": None}, "accepted_at": accepted_at, "choice": "keep_local"}


def _with_keep_entries(path):
    """Keep-only entries in two baselines: an unlinked photo and measurement
    (kept), a linked photo and a missing row (dropped), and the same photo
    named twice (the newest choice wins)."""
    conn = _connect(path)
    for cloud_id, entries in (
        ("902", {"local_only_images": [_entry("image", 22, "2026-12-01"), _entry("image", 99, "2026-12-01")],
                 "local_only_measurements": [_entry("measurement", 211, "2026-12-01")],
                 "cloud_only_images": [{"side": "cloud_only", "kind": "image", "cloud_id": "7555"}]}),
        ("901", {"local_only_images": [_entry("image", 11, "2026-12-01"), _entry("image", 22, "2026-12-05")]}),
    ):
        data = json.loads(conn.execute("SELECT snapshot FROM observation_sync_baselines WHERE cloud_id = ?",
                                       (cloud_id,)).fetchone()[0])
        data["accepted_asymmetry"] = entries
        conn.execute("UPDATE observation_sync_baselines SET snapshot = ? WHERE cloud_id = ?",
                     (json.dumps(data, sort_keys=True), cloud_id))
    conn.commit()
    conn.close()


def _c46_profile(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _with_keep_entries(path)
    return path


def _r2a_profile(tmp_path):
    """A profile an R2a branch build migrated: S3 and S4 done, keep entries in
    the observation baselines, no R2c table."""
    path = _pre_s3_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    for table in _KEPT_TABLES:
        conn.execute(f"DROP TABLE {table}")
    conn.execute("DELETE FROM observation_sync_meta WHERE key = ?", (state.R2C_KEPT_MARKER,))
    conn.commit()
    conn.close()
    _with_keep_entries(path)
    return path


def _rows(path, sql):
    conn = _connect(path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


@pytest.mark.parametrize("profile", [_c46_profile, _r2a_profile], ids=["c46cee9", "r2a"])
def test_keep_entries_become_records_of_their_rows(tmp_path, profile):
    path = profile(tmp_path)
    revisions = dict(_rows(path, "SELECT cloud_id, revision FROM observation_sync_baselines"))

    counts = _migrate(path)

    assert counts["kept_local_rows"] == 2
    photos = dict(_rows(path, "SELECT image_id, entry FROM sync_kept_local_photos"))
    assert set(photos) == {22}, "the linked photo 11 and the missing row 99 get no record"
    assert json.loads(photos[22])["accepted_at"] == "2026-12-05", "the newest choice of a row named twice"
    assert [row[0] for row in _rows(path, "SELECT measurement_id FROM sync_kept_local_measurements")] == [211]
    documents = {cloud_id: json.loads(text) for cloud_id, text in
                 _rows(path, "SELECT cloud_id, snapshot FROM observation_sync_baselines")}
    assert "accepted_asymmetry" not in documents["901"]
    assert documents["902"]["accepted_asymmetry"] == {
        "cloud_only_images": [{"side": "cloud_only", "kind": "image", "cloud_id": "7555"}]}
    assert dict(_rows(path, "SELECT cloud_id, revision FROM observation_sync_baselines")) == revisions, \
        "the keep set is the same: no new baseline revision"


def test_the_conversion_runs_once(tmp_path):
    path = _c46_profile(tmp_path)
    _migrate(path)
    before = _dump(path)
    _migrate(path)
    assert _dump(path) == before


def test_an_exception_inside_the_conversion_changes_nothing(tmp_path, monkeypatch):
    path = _c46_profile(tmp_path)
    before = _dump(path)
    calls = {"n": 0}
    real = state._unlinked_row

    def failing(cursor, table, local_id):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("injected")
        return real(cursor, table, local_id)

    monkeypatch.setattr(state, "_unlinked_row", failing)
    with pytest.raises(RuntimeError):
        _migrate(path)
    assert _dump(path) == before


def test_the_keep_tables_enforce_their_rows(tmp_path):
    path = _c46_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    try:
        conn.execute("INSERT INTO sync_kept_local_photos (image_id, entry, recorded_at) VALUES (12, '{}', 'x')")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO sync_kept_local_photos (image_id, entry, recorded_at) VALUES (98, '{}', 'x')")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO sync_kept_local_measurements (measurement_id, entry, recorded_at) "
                         "VALUES (98, '{}', 'x')")
        conn.execute("DELETE FROM images WHERE id = 22")
        assert conn.execute("SELECT COUNT(*) FROM sync_kept_local_photos WHERE image_id = 22").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM sync_kept_local_measurements").fetchone()[0] == 1, \
            "measurement 211 belongs to photo 21"
    finally:
        conn.close()


# ── (b) whose intent a queued photo removal carries ─────────────────────────

_C46_TOMBSTONES_DDL = """
    CREATE TABLE image_tombstones (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        deleted_cloud_id TEXT NOT NULL,
        deleted_at TEXT NOT NULL,
        delete_synced_at TEXT,
        deleted_storage_path TEXT,
        deleted_observation_cloud_id TEXT,
        local_observation_id INTEGER,
        local_image_id INTEGER,
        image_type TEXT,
        filepath TEXT,
        original_filepath TEXT
    )
"""

#: Records as the ``c46cee9`` writers leave them (all pending: that build
#: recorded an observed cloud removal as pending too).
_C46_RECORDS = [
    # deleted_cloud_id, storage path, local_image_id, filepath, synced
    ("deleted-here", "/photos/a.jpg", 7, "/photos/a.jpg", None),
    ("moved", "/photos/b.jpg", None, "/photos/b.jpg", None),
    ("moved-windows", "C:\\photos\\b2.jpg", None, None, None),
    ("observed", "user-1/901/c.webp", None, "/photos/c.jpg", None),
    ("cloud-copy", None, None, "/photos/d.jpg", None),          # its local image keeps the cloud id
    ("moved-fileless", None, None, None, None),                  # round 2 item 2, first case
    ("observed-fileless-survivor", None, None, None, None),      # round 2 item 2, second case
    ("observed-done", "user-1/901/e.webp", None, None, "2026-05-03 00:00:00"),
]


def _with_tombstones(path, *, r2a_reclassified=False):
    conn = _connect(path)
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'image_tombstones'").fetchone():
        conn.execute(_C46_TOMBSTONES_DDL)
    for cloud_id, storage, local_image, filepath, synced in _C46_RECORDS:
        conn.execute("INSERT INTO image_tombstones (deleted_cloud_id, deleted_at, delete_synced_at, "
                     "deleted_storage_path, local_image_id, filepath) VALUES (?, '2026-05-02 10:00:00', ?, ?, ?, ?)",
                     (cloud_id, synced, storage, local_image, filepath))
    if r2a_reclassified:
        # The R2a build's reclassification completed the path-less records no
        # local image held, at their own removal time.
        conn.execute("UPDATE image_tombstones SET delete_synced_at = deleted_at WHERE deleted_cloud_id IN "
                     "('observed', 'moved-fileless', 'observed-fileless-survivor')")
        conn.execute("INSERT INTO observation_sync_meta (key, value) VALUES "
                     "('r2a_observed_removals_reclassified', '{}')")
    conn.commit()
    conn.close()


def _intents(path):
    return {cloud_id: (intent, synced) for cloud_id, intent, synced in _rows(
        path, "SELECT deleted_cloud_id, intent, delete_synced_at FROM image_tombstones")}


_EXPECTED_INTENTS = {
    "deleted-here": ("local", None), "moved": ("local", None), "moved-windows": ("local", None),
    "observed": ("observed", "2026-05-02 10:00:00"),
    "cloud-copy": ("unknown", None), "moved-fileless": ("unknown", None),
    "observed-fileless-survivor": ("unknown", None),
    "observed-done": ("observed", "2026-05-03 00:00:00"),
}


def test_a_c46cee9_removal_queue_gets_each_records_intent(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _with_tombstones(path)

    counts = _migrate(path)

    assert _intents(path) == _EXPECTED_INTENTS
    assert counts["removals_observed_completed"] == 1 and counts["removals_intent_unknown"] == 3


def test_an_r2a_reclassification_guess_is_pending_again_as_unknown(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    conn.execute(_C46_TOMBSTONES_DDL)
    conn.execute("DELETE FROM observation_sync_meta WHERE key = ?", (state.R2C_REMOVAL_INTENT_MARKER,))
    conn.commit()
    conn.close()
    _with_tombstones(path, r2a_reclassified=True)

    _migrate(path)

    assert _intents(path) == _EXPECTED_INTENTS
    assert not _rows(path, "SELECT 1 FROM observation_sync_meta WHERE key = 'r2a_observed_removals_reclassified'")


def test_the_intent_column_enforces_its_values(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _with_tombstones(path)
    _migrate(path)
    conn = _connect(path)
    try:
        conn.execute("INSERT INTO image_tombstones (deleted_cloud_id, deleted_at) VALUES ('new', 'x')")
        assert conn.execute("SELECT intent FROM image_tombstones WHERE deleted_cloud_id = 'new'").fetchone() == \
            ("unknown",), "a row an older build writes has an unknown intent"
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO image_tombstones (deleted_cloud_id, deleted_at, intent) "
                         "VALUES ('bad', 'x', 'guess')")
    finally:
        conn.close()


def test_the_removal_conversion_runs_once(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _with_tombstones(path)
    _migrate(path)
    conn = _connect(path)
    conn.execute("INSERT INTO image_tombstones (deleted_cloud_id, deleted_at, deleted_storage_path) "
                 "VALUES ('later', 'x', 'user-1/901/f.webp')")
    conn.commit()
    conn.close()
    _migrate(path)
    assert _intents(path)["later"] == ("unknown", None), "converted once; later rows carry their writer's intent"


# ── (c) the local media signature per photo ─────────────────────────────────


def _signature(images, measurements):
    return json.dumps({"cloud_image_size_mode": "full", "render_version": "2",
                       "images": images, "measurements": measurements}, sort_keys=True, separators=(",", ":"))


def _with_signatures(path):
    conn = _connect(path)
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'settings'").fetchone():
        conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
    rows = [
        ("sporely_cloud_local_media_sig_obs_1", _signature(
            [{"id": 11, "notes": "p1"}, {"id": 12, "notes": "p2"}],
            [{"id": "111", "image_id": "11", "length_um": 9.5}, {"id": "112", "image_id": "11", "length_um": 10.25}])),
        # Photo 21 was signed under observation 1 too (moved since): the
        # entry of the observation it belongs to now (2) wins.
        ("sporely_cloud_local_media_sig_obs_2", _signature([{"id": 21, "notes": "p3"}], [])),
        ("sporely_cloud_local_media_sig_obs_3", _signature([{"id": 21, "notes": "old place"}], [])),
        ("sporely_cloud_local_media_sig_obs_77", _signature([{"id": 99}], [])),   # a missing observation
        ("sporely_cloud_local_media_sig_obs_4", ""),
    ]
    conn.executemany("INSERT INTO settings (key, value) VALUES (?, ?)", rows)
    conn.commit()
    conn.close()


def test_observation_signatures_are_split_into_photo_entries(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _with_signatures(path)

    counts = _migrate(path)

    entries = {image_id: (observation_id, json.loads(entry)) for image_id, observation_id, entry in
               _rows(path, "SELECT image_id, observation_id, entry FROM sync_photo_media_signatures")}
    assert set(entries) == {11, 12, 21}
    assert entries[11][0] == 1 and [m["id"] for m in entries[11][1]["measurements"]] == ["111", "112"]
    assert entries[12][1]["measurements"] == []
    assert entries[21][0] == 2 and entries[21][1]["image"]["notes"] == "p3"
    assert entries[11][1]["render_version"] == "2"
    assert counts["photo_media_signatures"] == 3
    assert not _rows(path, "SELECT key FROM settings WHERE key LIKE 'sporely_cloud_local_media_sig_obs_%'")


def test_the_signature_table_enforces_its_observation(tmp_path):
    path = _pre_s3_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    try:
        conn.execute("INSERT INTO sync_photo_media_signatures (image_id, observation_id, entry, stored_at) "
                     "VALUES (500, 1, '{}', 'x')")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO sync_photo_media_signatures (image_id, observation_id, entry, stored_at) "
                         "VALUES (501, 77, '{}', 'x')")
        conn.execute("DELETE FROM images WHERE observation_id = 1")
        conn.execute("DELETE FROM observations WHERE id = 1")
        assert conn.execute("SELECT COUNT(*) FROM sync_photo_media_signatures").fetchone()[0] == 0
    finally:
        conn.close()


def test_keep_marks_are_converted_on_first_use_too(tmp_path):
    """Round 1 item 8: a first use (self-healing, no startup migration) must
    not see an empty keep set while the baselines still hold the choices."""
    path = _r2a_profile(tmp_path)
    conn = _connect(path)
    try:
        state.ensure_observation_sync_state_schema(conn.cursor(), backfill=False)
        conn.commit()
        assert state.kept_local_ids(conn.cursor(), "photo") == {22}
    finally:
        conn.close()
