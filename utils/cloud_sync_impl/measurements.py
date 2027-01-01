"""Measurement push helpers: the remote measurement identity cache and the
remote measurement verification schedule.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S6 of the cloud-sync extraction. The per-observation measurement
push is the child reconciler's (``child_reconcile``, R2a).
"""

from __future__ import annotations

from database.schema import get_app_settings

from utils.cloud_sync_impl.common import (
    _join_select_columns,
    _safe_int,
)


_CLOUD_MEASUREMENT_RECONCILE_VERSION_SETTING = 'cloud_measurement_reconcile_version'


_CLOUD_MEASUREMENT_RECONCILE_VERSION = 1


def _cloud_measurement_remote_verification_due(
    *,
    full_pull: bool,
    child_safety_pull: bool,
    safety_pull_due: bool,
) -> tuple[bool, str]:
    """Select deep stamped-ID verification without weakening local repair."""
    if full_pull:
        return True, 'full_pull'

    settings = get_app_settings()
    stored_version = _safe_int(settings.get(_CLOUD_MEASUREMENT_RECONCILE_VERSION_SETTING))
    if stored_version != _CLOUD_MEASUREMENT_RECONCILE_VERSION:
        return True, f'version_{stored_version}_to_{_CLOUD_MEASUREMENT_RECONCILE_VERSION}'

    if child_safety_pull and safety_pull_due:
        return True, 'child_safety_pull'
    return False, 'fresh_watermark'


_SPORE_MEASUREMENT_SELECT_COLUMNS = _join_select_columns(
    'id',
    'image_id',
    'length_um',
    'width_um',
    'measurement_type',
    'gallery_rotation',
    'p1_x',
    'p1_y',
    'p2_x',
    'p2_y',
    'p3_x',
    'p3_y',
    'p4_x',
    'p4_y',
    'measured_at',
    'image_key',
    'thumb_key',
)
