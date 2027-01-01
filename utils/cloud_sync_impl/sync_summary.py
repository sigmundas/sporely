"""The counters of one sync (``sync_summary``) and the context that carries
them to whatever does the work. A leaf, so the write boundary can count what
it sent; ``progress`` words and judges the counters.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar

_CLOUD_SYNC_SUMMARY_CONTEXT: ContextVar[dict[str, int] | None] = ContextVar(
    'cloud_sync_summary',
    default=None,
)


_SYNC_SUMMARY_KEYS = (
    'observations_checked',
    'observations_redirtied_pending_local_images',
    'observations_patched',
    'observations_skipped_noop',
    'observations_deleted_remote',
    'images_checked',
    'images_prepared_local',
    'images_uploaded',
    'images_skipped_already_synced',
    'images_cloud_id_repaired',
    'images_deleted_remote',
    'measurements_checked',
    'measurements_patched',
    'measurements_skipped_noop',
    'calibrations_pushed',
    'calibrations_pulled',
    'calibrations_skipped_noop',
    'calibrations_conflicts',
    'calibration_reference_images_uploaded',
    'calibration_remote_lookups',
    'storage_quota_delta_rpc_calls',
    'remote_media_downloads',
    'remote_media_materializations',
    'cloud_writes',
)


def _cloud_sync_current_summary() -> dict[str, int] | None:
    try:
        return _CLOUD_SYNC_SUMMARY_CONTEXT.get()
    except Exception:
        return None


@contextmanager
def _cloud_sync_summary_scope(sync_summary: dict[str, int]):
    token = _CLOUD_SYNC_SUMMARY_CONTEXT.set(sync_summary)
    try:
        yield sync_summary
    finally:
        try:
            _CLOUD_SYNC_SUMMARY_CONTEXT.reset(token)
        except Exception:
            pass


def _new_sync_summary() -> dict[str, int]:
    return {key: 0 for key in _SYNC_SUMMARY_KEYS}


def _sync_summary_value(sync_summary: dict | None, key: str) -> int:
    try:
        return max(0, int((sync_summary or {}).get(key, 0) or 0))
    except Exception:
        return 0


def _increment_sync_summary(sync_summary: dict | None, key: str, amount: int = 1) -> None:
    if not isinstance(sync_summary, dict):
        return
    try:
        increment = max(0, int(amount))
    except Exception:
        increment = 0
    if increment <= 0:
        return
    sync_summary[key] = _sync_summary_value(sync_summary, key) + increment
