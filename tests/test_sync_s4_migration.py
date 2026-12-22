"""S4 and R3 of the desktop sync executor redesign: the local schema of §10.2
and §11.4 (``observation_sync_child_ops``, ``observation_sync_job_outputs``,
which replaced ``observation_sync_pending_jobs``, and
``sync_pending_file_installs``). R4 removed the resolution token table (a
resolution is a local rebase).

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

_S4_TABLES = ("observation_sync_child_ops", "observation_sync_job_outputs", "sync_pending_file_installs")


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
    for table in _S4_TABLES:
        conn.execute(f"DROP TABLE IF EXISTS {table}")
    conn.commit()
    conn.close()
    return path


def _tables(path) -> set[str]:
    conn = _connect(path)
    try:
        return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        conn.close()


def test_s4_creates_its_tables_and_every_measured_observation_owes_its_jobs(tmp_path):
    path = _s3_state_profile(tmp_path)
    assert not set(_S4_TABLES) & _tables(path)

    _migrate(path)

    assert set(_S4_TABLES) <= _tables(path)
    conn = _connect(path)
    # No output is recorded: a missing row is an owed job.
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_job_outputs").fetchone()[0] == 0
    conn.close()


def test_a_branch_databases_pending_jobs_table_is_replaced(tmp_path):
    """The current branch shape: the unreleased table, with rows and its
    marker, on a connection that enforces foreign keys."""
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    conn.execute("DROP TABLE observation_sync_job_outputs")
    conn.execute("""CREATE TABLE observation_sync_pending_jobs (
        observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE, job TEXT NOT NULL,
        account TEXT, cloud_id TEXT, link_generation INTEGER NOT NULL, input_digest TEXT,
        disclosure INTEGER NOT NULL DEFAULT 0, reason TEXT, recorded_at TEXT NOT NULL,
        PRIMARY KEY (observation_id, job))""")
    conn.execute("INSERT INTO observation_sync_pending_jobs (observation_id, job, link_generation, recorded_at) "
                 "VALUES (1, 'mosaic', 0, 'now')")
    conn.execute("INSERT INTO observation_sync_meta (key, value) VALUES ('s4_child_ops_pending_jobs', '{}')")
    _insert_op(conn)
    conn.commit()
    conn.close()
    before = _dump(path)

    _migrate(path)

    assert "observation_sync_pending_jobs" not in _tables(path)
    after = _dump(path)
    assert after["observation_sync_job_outputs"] == []
    for table in ("observations", "images", "spore_measurements", "observation_sync_child_ops",
                  "observation_sync_baselines", "child_sync_baselines"):
        assert after[table] == before[table], table
    conn = _connect(path)
    assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
    conn.close()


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
    _migrate(path)
    assert _dump(path) == once


def test_a_failure_mid_s4_migration_changes_nothing(tmp_path, monkeypatch):
    path = _s3_state_profile(tmp_path)
    before = _dump(path)
    # The last S4 statement fails, after the other tables are created.
    monkeypatch.setattr(state, "_FILE_INSTALLS_SQL", "CREATE TABLE broken (")
    with pytest.raises(sqlite3.OperationalError):
        _migrate(path)
    assert _dump(path) == before
    monkeypatch.undo()
    _migrate(path)
    assert set(_S4_TABLES) <= _tables(path)


def test_a_fresh_database_has_the_s4_tables(tmp_path):
    from tests.test_sync_s3_migration import _fresh

    conn = _fresh(tmp_path)
    names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert {"observation_sync_child_ops", "observation_sync_job_outputs"} <= names
    assert "observation_sync_pending_jobs" not in names
    assert "observation_sync_tokens" not in names
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_job_outputs").fetchone()[0] == 0
    conn.close()


def _insert_op(conn, **overrides):
    values = dict(observation_id=1, kind="photo", unit_key="photo:7001", op="patch", authority="automatic",
                  link_generation=0, account="user-1", expected_row_version=3, sent="{}", before="{}",
                  delivery=1, state="sending", created_at="2026-12-18T00:00:00+00:00")
    values.update(overrides)
    columns = ", ".join(values)
    conn.execute(f"INSERT INTO observation_sync_child_ops ({columns}) VALUES "
                 f"({', '.join('?' for _ in values)})", tuple(values.values()))


def _record_output(conn, observation_id, job, **overrides):
    values = dict(observation_id=observation_id, job=job, account="user-1", cloud_id="901", link_generation=0,
                  input_digest="d1", acknowledged_at="now")
    values.update(overrides)
    conn.execute(f"INSERT INTO observation_sync_job_outputs ({', '.join(values)}) VALUES "
                 f"({', '.join('?' for _ in values)})", tuple(values.values()))


def test_s4_state_with_foreign_keys_on(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    # Must pass: operations, a job output, a file install.
    _insert_op(conn)
    _insert_op(conn, observation_id=2, unit_key="photo:7003", authority="converge")
    _record_output(conn, 2, "mosaic")
    conn.execute("INSERT INTO sync_pending_file_installs (image_id, reason, old_path, new_path, created_at) "
                 "VALUES (11, 'materialize', '/a', '/b', 'now')")
    conn.commit()
    # Must fail: an observation that does not exist, a second operation of
    # the same row, an unknown kind, state, authority (a resolution writes
    # nothing to the cloud, R4) or job.
    failures = [
        lambda: _insert_op(conn, unit_key="photo:x1", authority="resolution"),
        lambda: _insert_op(conn, observation_id=999, unit_key="photo:x2"),
        lambda: _insert_op(conn),
        lambda: _insert_op(conn, unit_key="photo:x3", kind="calibration"),
        lambda: _insert_op(conn, unit_key="photo:x4", state="done"),
        lambda: _insert_op(conn, unit_key="photo:x5", authority="anyone"),
        lambda: _insert_op(conn, unit_key="photo:x6", op="merge"),
        lambda: _record_output(conn, 1, "cover_keys"),
        lambda: _record_output(conn, 999, "mosaic"),
        lambda: _record_output(conn, 1, "mosaic", account=None),
        lambda: conn.execute("INSERT INTO sync_pending_file_installs (image_id, reason, old_path, new_path, "
                             "created_at) VALUES (999, 'materialize', '/a', '/b', 'now')"),
    ]
    for failure in failures:
        with pytest.raises(sqlite3.IntegrityError):
            failure()
    conn.rollback()
    # Cascades: deleting an observation removes its operations and job outputs;
    # deleting a photo removes its staged installs.
    conn.execute("DELETE FROM images WHERE id = 11")
    assert conn.execute("SELECT COUNT(*) FROM sync_pending_file_installs").fetchone()[0] == 0
    conn.execute("DELETE FROM observations WHERE id = 2")
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_child_ops WHERE observation_id = 2").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_job_outputs WHERE observation_id = 2").fetchone()[0] == 0
    conn.commit()
    conn.close()


def test_unlinking_drops_operations(tmp_path):
    path = _s3_state_profile(tmp_path)
    _migrate(path)
    conn = _connect(path)
    _insert_op(conn)
    state.forget_cloud_binding(conn.cursor(), 1, status="dirty")
    assert conn.execute("SELECT COUNT(*) FROM observation_sync_child_ops").fetchone()[0] == 0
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
