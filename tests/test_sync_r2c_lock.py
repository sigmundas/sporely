"""R2c: one sync at a time (redesign §11.8 R2c, owner decision 2026-12-22 A)."""

from __future__ import annotations

import subprocess
import sys
import textwrap
import threading
import time

import pytest

from database import schema
from utils import cloud_sync
from utils.cloud_sync_impl import resolution, sync_lock
from utils.cloud_sync_impl.sync_lock import SyncBusyError, exclusive_sync


class _Holder:
    """Holds the sync lock in another thread until released."""

    def __init__(self):
        self.taken = threading.Event()
        self.release = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        with exclusive_sync():
            self.taken.set()
            self.release.wait(10)

    def __enter__(self):
        self.thread.start()
        assert self.taken.wait(5)
        return self

    def __exit__(self, *exc):
        self.release.set()
        self.thread.join(5)


def test_the_lock_is_reentrant_for_its_thread():
    with exclusive_sync():
        with exclusive_sync():
            assert sync_lock.sync_lock_held()
        assert sync_lock.sync_lock_held()
    assert not sync_lock.sync_lock_held()


def test_a_second_thread_is_refused_while_a_sync_runs_and_admitted_after():
    with _Holder():
        with pytest.raises(SyncBusyError):
            with exclusive_sync():
                pass
    with exclusive_sync():
        pass


@pytest.mark.parametrize("entry", ["sync_all", "push_all", "pull_all", "materialize_cloud_media_for_observation"])
def test_every_sync_entry_point_is_refused_before_it_reads_anything(entry):
    class _Untouchable:
        def __getattr__(self, name):
            raise AssertionError(f"the refused entry point used the client ({name})")

    with _Holder():
        with pytest.raises(SyncBusyError):
            if entry == "materialize_cloud_media_for_observation":
                getattr(cloud_sync, entry)(_Untouchable(), 1)
            else:
                getattr(cloud_sync, entry)(_Untouchable())


def test_upload_again_and_the_mosaic_backfill_are_sync_entry_points():
    from utils.cloud_sync_impl import observation_create, spore_mosaic

    with _Holder():
        with pytest.raises(SyncBusyError):
            observation_create.recreate_uncertain_creates([1])
        with pytest.raises(SyncBusyError):
            spore_mosaic.backfill_public_spore_mosaics(object())


def test_a_waiting_entry_runs_once_the_sync_has_finished():
    ran = []
    holder = _Holder()
    with holder:
        def release_soon():
            time.sleep(0.3)
            holder.release.set()
        threading.Thread(target=release_soon, daemon=True).start()
        started = time.monotonic()
        with exclusive_sync(wait=5.0):
            ran.append(time.monotonic() - started)
    assert ran and ran[0] >= 0.2


def test_apply_is_refused_with_a_clear_status_during_a_long_sync(monkeypatch):
    monkeypatch.setattr(sync_lock, "APPLY_SYNC_WAIT_SECONDS", 0.3)
    with _Holder():
        with pytest.raises(SyncBusyError) as refused:
            resolution.apply_resolution(1, {"items": []})
    assert "sync is running" in str(refused.value)


def test_a_second_app_instance_on_the_same_profile_is_excluded(tmp_path):
    """The file lock excludes another process (a second app instance)."""
    lock_path = f"{schema.get_database_path()}.sync-lock"
    script = textwrap.dedent(f"""
        import os, sys
        handle = open({lock_path!r}, 'a+b')
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        print('held', flush=True)
        sys.stdin.readline()
    """)
    other = subprocess.Popen([sys.executable, "-c", script], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             text=True)
    try:
        assert other.stdout.readline().strip() == "held"
        with pytest.raises(SyncBusyError):
            with exclusive_sync(wait=0.3):
                pass
        assert not sync_lock.sync_lock_held()
    finally:
        other.stdin.write("\n")
        other.stdin.flush()
        other.wait(5)
    with exclusive_sync():
        pass


def test_a_database_the_startup_migration_never_saw_is_refused(tmp_path, monkeypatch):
    """Owner decision 2026-12-22 (2): one migration entry point; a sync on a
    database without the startup migration's R2c markers is refused before
    anything is read or written."""
    import sqlite3

    from database import observation_sync_state as state
    from utils.cloud_sync_impl.errors import SyncMigrationMissingError

    path = tmp_path / "unmigrated.db"
    sqlite3.connect(path).close()
    monkeypatch.setattr(schema, "get_connection", lambda: sqlite3.connect(path))
    with pytest.raises(SyncMigrationMissingError):
        with exclusive_sync():
            pytest.fail("entered")
    conn = sqlite3.connect(path)
    try:
        conn.execute("CREATE TABLE observations (id INTEGER PRIMARY KEY, cloud_id TEXT)")
        conn.execute("CREATE TABLE images (id INTEGER PRIMARY KEY, cloud_id TEXT)")
        conn.execute("CREATE TABLE spore_measurements (id INTEGER PRIMARY KEY, cloud_id TEXT)")
        conn.execute("CREATE TABLE image_tombstones (id INTEGER PRIMARY KEY, deleted_cloud_id TEXT, "
                     "deleted_at TEXT, delete_synced_at TEXT, deleted_storage_path TEXT, local_image_id INTEGER, "
                     "filepath TEXT, original_filepath TEXT)")
        state.ensure_observation_sync_state_schema(conn.cursor())
        conn.commit()
        assert state.sync_state_migrated(conn.cursor())
    finally:
        conn.close()
    with exclusive_sync():
        assert sync_lock.sync_lock_held()


def test_the_repair_tool_never_migrates_a_profile(tmp_path, monkeypatch, capsys):
    """R2b challenge round 1 item 4: one migration entry point; --apply on
    an unmigrated profile is refused."""
    import sqlite3

    from tools import sync_b2_repair

    path = tmp_path / "unmigrated.db"
    sqlite3.connect(path).execute("CREATE TABLE observations (id INTEGER PRIMARY KEY)").connection.close()
    monkeypatch.setattr(schema, "get_database_path", lambda: str(path))
    monkeypatch.setattr("sys.argv", ["sync_b2_repair", "--apply"])

    assert sync_b2_repair.main() == 2
    conn = sqlite3.connect(path)
    try:
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'observation_sync_meta'").fetchone()
    finally:
        conn.close()
