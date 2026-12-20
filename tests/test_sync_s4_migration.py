"""S4 of the desktop sync executor redesign: the local schema of §10.2 that
S4 creates (``observation_sync_tokens`` before ``observation_sync_child_ops``,
``observation_sync_pending_jobs`` with its owed-by-default backfill,
``sync_pending_file_installs``).

The S3-state database is the synthetic profile of ``test_sync_s3_migration``
(fake data, round coordinates) migrated to S3, with a microscope photo that
has measurements and a settings row binding the account. Every connection
enforces foreign keys, as the app's ``get_connection`` does.
"""

from __future__ import annotations

import sqlite3

import pytest

from database import observation_sync_state as state
from tests.test_sync_s3_migration import _connect, _dump, _migrate, _pre_s3_profile

_S4_TABLES = ("observation_sync_tokens", "observation_sync_child_ops", "observation_sync_pending_jobs",
              "sync_pending_file_installs")


def _s3_state_profile(tmp_path):
    """The profile as the S3 build leaves it: S3 migrated, no S4 table."""
    path = _pre_s3_profile(tmp_path)
    conn = _connect(path)
    conn.execute("ALTER TABLE images ADD COLUMN image_type TEXT")
    conn.execute("UPDATE images SET image_type = 'microscope' WHERE id = 11")
    conn.execute("UPDATE images SET image_type = 'field' WHERE id <> 11")
    conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO settings VALUES ('linked_cloud_user_id', 'user-test')")
    conn.commit()
    conn.close()
    _migrate(path)
    conn = _connect(path)
    for table in ("observation_sync_child_ops", "observation_sync_tokens", "observation_sync_pending_jobs",
                  "sync_pending_file_installs"):
        conn.execute(f"DROP TABLE IF EXISTS {table}")
    conn.execute("DELETE FROM observation_sync_meta WHERE key = ?", (state.S4_MIGRATION_MARKER,))
    conn.commit()
    conn.close()
    return path


def _tables(path) -> set[str]:
    conn = _connect(path)
    try:
        return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        conn.close()


def test_s4_creates_its_tables_and_records_the_owed_jobs(tmp_path):
    path = _s3_state_profile(tmp_path)
    assert not set(_S4_TABLES) & _tables(path)

    counts = _migrate(path)

    assert set(_S4_TABLES) <= _tables(path)
    # Observation 1 (linked, a measured microscope photo) owes its mosaic and
    # spore summary; the others have no measured microscope photo.
    assert counts["pending_jobs_owed"] == 2
    conn = _connect(path)
    rows = conn.execute(
        "SELECT observation_id, job, account, cloud_id, link_generation, input_digest, disclosure, reason "
        "FROM observation_sync_pending_jobs ORDER BY job").fetchall()
    conn.close()
    # The account lives in the app's profile settings, not here: the debt is
    # bound to the cloud observation and the link generation.
    assert rows == [(1, "mosaic", None, "901", 0, None, 1, "migration"),
                    (1, "spore_summary", None, "901", 0, None, 1, "migration")]


def test_s4_leaves_the_s3_state_unchanged(tmp_path):
    path = _s3_state_profile(tmp_path)
    before = _dump(path)
    _migrate(path)
    after = _dump(path)
    for table in ("observation_sync_reviews", "observation_sync_baselines", "child_sync_baselines",
                  "observations", "images", "spore_measurements"):
        assert after[table] == before[table], table


def test_s4_migration_is_idempotent(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    once = _dump(path)
    counts = _migrate(path)
    assert _dump(path) == once
    assert "pending_jobs_owed" not in counts or counts["pending_jobs_owed"] == 0


def test_a_failure_mid_s4_migration_changes_nothing(tmp_path, monkeypatch):
    path = _s3_state_profile(tmp_path)
    before = _dump(path)

    def failing():
        raise sqlite3.OperationalError("injected: disk I/O error")

    # After the S4 tables are created, inside the owed-jobs backfill.
    monkeypatch.setattr(state, "_now", failing)
    with pytest.raises(sqlite3.OperationalError):
        _migrate(path)
    assert _dump(path) == before
    monkeypatch.undo()
    _migrate(path)
    assert set(_S4_TABLES) <= _tables(path)


def test_a_fresh_database_has_the_s4_tables_and_no_owed_job(tmp_path):
    from tests.test_sync_s3_migration import _fresh

    conn = _fresh(tmp_path)
    names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert {"observation_sync_tokens", "observation_sync_child_ops", "observation_sync_pending_jobs"} <= names
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_pending_jobs").fetchone()[0] == 0
    conn.close()


def _insert_op(conn, **overrides):
    values = dict(observation_id=1, kind="photo", unit_key="photo:7001", op="patch", authority="automatic",
                  token_id=None, link_generation=0, account="user-1", expected_row_version=3, sent="{}", before="{}",
                  delivery=1, state="sending", created_at="2026-12-18T00:00:00+00:00")
    values.update(overrides)
    columns = ", ".join(values)
    conn.execute(f"INSERT INTO observation_sync_child_ops ({columns}) VALUES "
                 f"({', '.join('?' for _ in values)})", tuple(values.values()))


def test_s4_state_with_foreign_keys_on(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    # Must pass: an operation without a token, a token, an operation under it,
    # a pending job, a file install.
    _insert_op(conn)
    conn.execute("INSERT INTO observation_sync_tokens (observation_id, link_generation, account, decisions, "
                 "side_effects, created_at) VALUES (2, 0, 'user-test', '[]', '{}', 'now')")
    token = conn.execute("SELECT token_id FROM observation_sync_tokens").fetchone()[0]
    _insert_op(conn, observation_id=2, unit_key="photo:7003", token_id=token, authority="resolution")
    conn.execute("INSERT INTO observation_sync_pending_jobs (observation_id, job, link_generation, recorded_at) "
                 "VALUES (2, 'mosaic', 0, 'now')")
    conn.execute("INSERT INTO sync_pending_file_installs (image_id, reason, old_path, new_path, created_at) "
                 "VALUES (11, 'materialize', '/a', '/b', 'now')")
    conn.commit()
    # Must fail: a token that does not exist, an observation that does not
    # exist, a second operation of the same row, an unknown kind, state,
    # authority or job, a second token of one observation.
    failures = [
        lambda: _insert_op(conn, unit_key="photo:x1", token_id=999),
        lambda: _insert_op(conn, observation_id=999, unit_key="photo:x2"),
        lambda: _insert_op(conn),
        lambda: _insert_op(conn, unit_key="photo:x3", kind="calibration"),
        lambda: _insert_op(conn, unit_key="photo:x4", state="done"),
        lambda: _insert_op(conn, unit_key="photo:x5", authority="anyone"),
        lambda: _insert_op(conn, unit_key="photo:x6", op="merge"),
        lambda: conn.execute("INSERT INTO observation_sync_pending_jobs (observation_id, job, link_generation, "
                             "recorded_at) VALUES (1, 'unknown', 0, 'now')"),
        lambda: conn.execute("INSERT INTO observation_sync_pending_jobs (observation_id, job, link_generation, "
                             "recorded_at) VALUES (999, 'mosaic', 0, 'now')"),
        lambda: conn.execute("INSERT INTO observation_sync_tokens (observation_id, link_generation, account, "
                             "decisions, side_effects, created_at) VALUES (2, 0, 'u', '[]', '{}', 'now')"),
        lambda: conn.execute("INSERT INTO sync_pending_file_installs (image_id, reason, old_path, new_path, "
                             "created_at) VALUES (999, 'materialize', '/a', '/b', 'now')"),
    ]
    for failure in failures:
        with pytest.raises(sqlite3.IntegrityError):
            failure()
    # A token still referenced by an operation cannot be deleted alone.
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("DELETE FROM observation_sync_tokens WHERE token_id = ?", (token,))
    conn.rollback()
    # Cascades: deleting an observation removes its operations, token and
    # jobs; deleting a photo removes its staged installs.
    conn.execute("DELETE FROM images WHERE id = 11")
    assert conn.execute("SELECT COUNT(*) FROM sync_pending_file_installs").fetchone()[0] == 0
    conn.execute("DELETE FROM observations WHERE id = 2")
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_child_ops WHERE observation_id = 2").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_tokens").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_pending_jobs WHERE observation_id = 2").fetchone()[0] == 0
    conn.commit()
    conn.close()


def test_unlinking_drops_operations_and_tokens_and_keeps_owed_jobs(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    _insert_op(conn)
    state.forget_cloud_binding(conn.cursor(), 1, status="dirty")
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_child_ops").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_pending_jobs WHERE observation_id = 1").fetchone()[0] == 2
    # A relink owes the jobs to the new target, inputs unknown.
    conn.execute("UPDATE observations SET cloud_id = '9901', sync_link_generation = 1 WHERE id = 1")
    state.rebind_pending_jobs(conn.cursor(), 1, "9901", 1)
    assert {tuple(r) for r in conn.execute(
        "SELECT job, cloud_id, link_generation, input_digest FROM observation_sync_pending_jobs")} == {
        ("mosaic", "9901", 1, None), ("spore_summary", "9901", 1, None)}
    conn.commit()
    conn.close()


def test_a_child_operation_keeps_the_observation_pending(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    state.refresh_sync_status(conn.cursor(), 1)
    assert conn.execute("SELECT sync_status FROM observations WHERE id = 1").fetchone()[0] == "synced"
    _insert_op(conn)
    state.refresh_sync_status(conn.cursor(), 1)
    assert conn.execute("SELECT sync_status FROM observations WHERE id = 1").fetchone()[0] == "dirty"
    conn.commit()
    conn.close()


def test_a_pending_job_acknowledgement_needs_its_target_and_current_digest(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    cursor = conn.cursor()
    state.record_pending_job(cursor, 1, "mosaic", reason="test", input_digest="d2")
    assert not state.acknowledge_pending_job(cursor, 1, "spore_summary", input_digest="d2", cloud_id="901",
                                             link_generation=0), "inputs unknown (NULL): never acknowledged"
    assert not state.acknowledge_pending_job(cursor, 1, "mosaic", input_digest="d1", cloud_id="901",
                                             link_generation=0)
    assert not state.acknowledge_pending_job(cursor, 1, "mosaic", input_digest="d2", cloud_id="other",
                                             link_generation=0)
    assert state.acknowledge_pending_job(cursor, 1, "mosaic", input_digest="d2", cloud_id="901",
                                         link_generation=0)
    assert state.disclosure_jobs_pending(cursor, 1) == ["spore_summary"]
    conn.commit()
    conn.close()


def test_portable_export_and_the_archive_inventory_cover_the_s4_tables():
    import inspect

    from utils.archive import inventory, portable_export

    source = inspect.getsource(portable_export)
    for table in _S4_TABLES:
        assert table in source
        assert inventory.MAIN_DATABASE_TABLES[table].portable.name == "EXCLUDE"


def test_a_child_operation_names_its_account(tmp_path):
    # R1 (S4a round 3): the record persists the account it is sent for.
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    with pytest.raises(sqlite3.IntegrityError):
        _insert_op(conn, account=None)
    conn.close()
