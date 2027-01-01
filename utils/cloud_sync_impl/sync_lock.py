"""One sync at a time (redesign §11.8 R2c, owner decision 2026-12-22 A).

Every sync entry point (push, pull, Download from Cloud, the conflict
dialog's Apply, media materialization, the mosaic backfill, "Upload
again", "Import to this computer") and the switch to another database folder
run inside :func:`exclusive_sync`. Two locks, taken in order:

- a process-wide lock owned by one thread at a time, re-entrant for that
  thread (``resolve_conflict`` applies, then pushes; a push may call the
  materializer);
- an operating system file lock on ``<database file>.sync-lock``, held while
  the outermost section runs, so a second app instance on the same profile
  is excluded too. The operating system releases it when the process ends:
  a crash leaves no stale lease, and no SQLite write transaction is held for
  the length of a sync (§10.5 (d)).

A caller that cannot wait is refused with :class:`SyncBusyError`; nothing has
been read or written then. A database the startup migration has not migrated
is refused with :class:`SyncMigrationMissingError` (owner decision
2026-12-22): sync state is created only by ``init_database``.
"""

from __future__ import annotations

import contextlib
import functools
import os
import threading
import time

from utils.cloud_sync_impl.errors import CloudSyncError, SyncMigrationMissingError

#: How long the conflict dialog's Apply waits for a running sync.
APPLY_SYNC_WAIT_SECONDS = 30.0

SYNC_BUSY_MESSAGE = 'Another Sporely Cloud sync is running. Try again when it has finished.'

_process_lock = threading.Lock()
_held = threading.local()


class SyncBusyError(CloudSyncError):
    """Another sync entry point holds the sync lock (in this app or in a
    second instance on the same profile)."""

    def __init__(self, message: str = SYNC_BUSY_MESSAGE):
        super().__init__(message)


def _lock_path() -> str:
    from database.schema import get_database_path

    # (One file for one database, whatever path or link names it.)
    return f'{os.path.realpath(get_database_path())}.sync-lock'


def _try_file_lock(handle) -> bool:
    if os.name == 'nt':
        import msvcrt

        try:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            return True
        except OSError:
            return False
    import fcntl

    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _file_unlock(handle) -> None:
    if os.name == 'nt':
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        return
    import fcntl

    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _require_migrated() -> None:
    from database import observation_sync_state as state
    from database.schema import get_connection

    conn = get_connection()
    try:
        migrated = state.sync_state_migrated(conn.cursor())
    finally:
        conn.close()
    if not migrated:
        raise SyncMigrationMissingError()


def sync_lock_held() -> bool:
    """Whether the calling thread holds the sync lock."""
    return bool(getattr(_held, 'depth', 0))


@contextlib.contextmanager
def exclusive_sync(*, wait: float = 0.0, migrated: bool = True):
    """Hold the sync lock for the block; ``wait`` seconds at most (0: refuse
    at once). Re-entrant for the thread that holds it. ``migrated=False``:
    for the switch to another database, which reads no sync state."""
    depth = getattr(_held, 'depth', 0)
    if depth:
        _held.depth = depth + 1
        try:
            yield
        finally:
            _held.depth -= 1
        return
    deadline = time.monotonic() + max(0.0, float(wait))
    acquired = _process_lock.acquire(timeout=float(wait)) if wait > 0 else _process_lock.acquire(blocking=False)
    if not acquired:
        raise SyncBusyError()
    handle = None
    try:
        path = _lock_path()
        os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
        handle = open(path, 'a+b')
        while not _try_file_lock(handle):
            if time.monotonic() >= deadline:
                raise SyncBusyError()
            time.sleep(0.2)
        # (After the wait: the database may have been switched meanwhile.)
        if migrated:
            _require_migrated()
    except BaseException:
        if handle is not None:
            handle.close()
        _process_lock.release()
        raise
    _held.depth = 1
    try:
        yield
    finally:
        _held.depth = 0
        try:
            _file_unlock(handle)
        finally:
            handle.close()
            _process_lock.release()


def exclusive_sync_entry(*, waits: bool = False):
    """Decorator: run the function under :func:`exclusive_sync`. ``waits``:
    wait up to ``APPLY_SYNC_WAIT_SECONDS`` for a running sync (the conflict
    dialog's Apply), else refuse at once."""
    def decorate(function):
        @functools.wraps(function)
        def wrapper(*args, **kwargs):
            with exclusive_sync(wait=APPLY_SYNC_WAIT_SECONDS if waits else 0.0):
                return function(*args, **kwargs)
        return wrapper
    return decorate
