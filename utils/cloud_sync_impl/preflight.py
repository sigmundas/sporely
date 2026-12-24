"""Observation push preflight: three-way conflict analysis against the snapshot.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S4 of the cloud-sync extraction, except that ``_load_local_measurement_lookup``
sets ``sqlite3.Row`` instead of ``__import__('sqlite3').Row`` (the same object):
owners may not use dynamic import machinery.
"""

from __future__ import annotations

import sqlite3

from database.schema import get_connection

import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.common import (
    _normalize_cloud_media_key,
    _safe_int,
)
from utils.cloud_sync_impl.exif import _captured_at_is_pull_injected
from utils.cloud_sync_impl.image_payloads import (
    _apply_pushed_sample_fields,
    _deleted_remote_image_identity_keys,
    _is_metadata_only_anchor_row,
    _preserve_unedited_remote_image_values,
    _remote_image_payload,
)
from utils.cloud_sync_impl.image_policy import (
    _local_image_is_metadata_only_anchor_source,
    should_pull_cloud_image_to_desktop,
)
from utils.cloud_sync_impl.local_files import _resolve_existing_local_image_asset_path
from utils.cloud_sync_impl.photo_decision import (  # noqa: F401  (owner re-export: callers import them here)
    REVIEW,
    _image_calibration_uuid,
    _local_image_snapshot_payload,
    classify_photo,
)
from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_REVIEW, classify_measurement
from utils.cloud_sync_impl.push_payloads import (
    _analyze_observation_field_changes,
    _baseline_observation_compare_payload,
)
from utils.cloud_sync_impl.reconciliation.images import (
    _analyze_image_changes,
    _image_identity_keys,
    _image_metadata_payload,
)
from utils.cloud_sync_impl.reconciliation.report import (
    _format_observation_metadata_field_label,
    ObservationPushConflictReport,
)
from utils.cloud_sync_impl.tombstones import _local_tombstoned_cloud_image_ids


def _locally_tombstoned_snapshot_image_identity_keys(
    baseline_images: list[dict] | None,
) -> set[str]:
    baseline_rows = [dict(row or {}) for row in (baseline_images or [])]
    cloud_ids = [str(row.get('id') or '').strip() for row in baseline_rows]
    tombstoned_cloud_ids = _local_tombstoned_cloud_image_ids(cloud_ids)
    keys: set[str] = set()
    for row in baseline_rows:
        if str(row.get('id') or '').strip() in tombstoned_cloud_ids:
            keys.update(_image_identity_keys(row))
    return keys


def _no_baseline_image_differences(
    local_payload: dict | None,
    local_img: dict | None,
    remote_payload: dict | None,
) -> dict[str, tuple]:
    """Fields where a linked image with no baseline row differs local vs cloud.

    ``local_payload`` is ``_local_image_snapshot_payload`` of the local row
    ``local_img``; ``remote_payload`` is ``_remote_image_payload`` of the cloud
    row. Returns ``{field: (local, remote)}``. Which copy changed is unknown,
    so any difference is an owner decision. The push gate and conflict review
    both classify no-baseline images through this one comparison.
    """
    remote_meta = _image_metadata_payload(remote_payload)
    local_meta = _image_metadata_payload(local_payload)
    _preserve_unedited_remote_image_values(
        local_meta, local_img, remote_meta,
        captured_at_pull_injected=_captured_at_is_pull_injected(local_img),
    )
    for key in set(remote_meta) - set(local_meta):
        local_meta[key] = remote_meta[key]
    # The push gate's normalization: what the push sends, in the cloud's
    # representation (``photo_decision.classify_photo``).
    _apply_pushed_sample_fields(local_meta, local_img)
    remote_meta = dict(remote_meta)
    _apply_pushed_sample_fields(remote_meta, remote_meta)
    context = compare.PhotoContext(
        baseline_present=False,
        local_is_anchor_source=_local_image_is_metadata_only_anchor_source(local_img),
        remote_is_anchor=_is_metadata_only_anchor_row(remote_payload),
    )
    return {
        key: (local_meta.get(key), remote_meta.get(key))
        for key in compare.differing(
            compare.PHOTO, sorted(set(local_meta) | set(remote_meta)), local_meta, remote_meta,
            context=context, missing_differs=True,
        )
    }


def _analyze_observation_push_conflicts(
    *,
    local_obs: dict | None,
    local_images: list[dict] | None,
    local_measurements_by_cloud_id: dict[str, dict] | None,
    remote_obs: dict | None,
    remote_images: list[dict] | None,
    remote_measurements: list[dict] | None,
    baseline_snapshot: dict | None,
) -> ObservationPushConflictReport:
    """Detect per-observation conflicts before push_all mutates cloud state.

    The three input sides — local rows, fetched remote rows, and the stored
    sync baseline (``_load_cloud_observation_snapshot`` / parsed) — are the
    same primitives pull_all uses. Returned categories align with the review
    reasons pull_all emits so a single review dialog covers both directions:

    * ``observation`` — obs metadata field conflict
      (via :func:`_analyze_observation_field_changes` ``conflict_fields``).
    * ``images`` — a shared image was edited on both sides.
    * ``measurements`` — a shared spore measurement differs local vs remote
      (one decision per measurement, as the child reconciler decides it).
    * ``remote_removed_media`` — cloud removed an image still present locally
      (mirrors pull_all's ``removed_keys`` review-needed guard).
    """
    baseline_snapshot = dict(baseline_snapshot or {})
    baseline_obs = _baseline_observation_compare_payload(
        baseline_snapshot.get('observation') or {}
    )
    baseline_images = [dict(row or {}) for row in (baseline_snapshot.get('images') or [])]

    # ---- Observation metadata: three-way conflict fields ----
    field_changes = _analyze_observation_field_changes(local_obs, remote_obs, baseline_obs)
    conflict_fields = list(field_changes.get('conflict_fields') or [])
    if local_measurements_by_cloud_id or remote_measurements:
        # Derived statistics follow the selected scientific measurement set;
        # they are never an independent winner-takes-all field conflict.
        conflict_fields = [field for field in conflict_fields if field != 'spore_statistics']
    field_labels = [
        _format_observation_metadata_field_label(field)
        for field in sorted(set(conflict_fields))
    ]

    # ---- Image removals: mirror pull_all "cloud removed local image files" ----
    # (A row the cloud holds as removed is an ordinary removal, recorded as
    # its tombstone; only a photo missing from the cloud is reviewed.)
    tombstoned_remote_image_keys = (
        _deleted_remote_image_identity_keys(remote_images)
        | _locally_tombstoned_snapshot_image_identity_keys(baseline_images)
    )
    remote_images = [row for row in remote_images or [] if not str((row or {}).get('deleted_at') or '').strip()]
    remote_image_payloads = [_remote_image_payload(img) for img in remote_images]
    remote_image_changes = _analyze_image_changes(
        remote_image_payloads,
        baseline_images,
        ignored_keys=tombstoned_remote_image_keys,
    )
    remote_removed_image_keys = list(remote_image_changes.get('removed_keys') or [])

    # ---- Image metadata: one decision per linked photo (reconcile_child) ----
    # A photo changed on both sides, in any fields, or one without a baseline
    # whose sides differ, is a review of that photo (no automatic merge).
    baseline_rows_by_cloud_id = {
        str(row.get('id') or '').strip(): row
        for row in baseline_images
        if str(row.get('id') or '').strip()
    }
    remote_rows_by_cloud_id = {
        str(row.get('id') or '').strip(): dict(row or {})
        for row in remote_images
        if str((row or {}).get('id') or '').strip()
    }
    image_conflict_keys: list[str] = []
    for img in local_images or []:
        cloud_image_id = str((img or {}).get('cloud_id') or '').strip()
        remote_row = remote_rows_by_cloud_id.get(cloud_image_id)
        if not cloud_image_id or remote_row is None:
            continue
        decision = classify_photo(dict(img or {}), remote_row, baseline_rows_by_cloud_id.get(cloud_image_id))
        if decision.action == REVIEW and f'cloud:{cloud_image_id}' not in image_conflict_keys:
            image_conflict_keys.append(f'cloud:{cloud_image_id}')
    image_conflict_keys.sort()

    # ---- Measurements: mirror pull-side conflict detection (no apply) ----
    remote_measurements = list(remote_measurements or [])
    remote_image_lookup = {
        str(row.get('id') or '').strip(): row
        for row in remote_images
        if str(row.get('id') or '').strip()
    }
    tombstoned_remote_image_ids = _local_tombstoned_cloud_image_ids(list(remote_image_lookup.keys()))
    local_measurements_by_cloud_id = dict(local_measurements_by_cloud_id or {})

    measurement_conflict_ids: list[int] = []
    seen_local_ids: set[int] = set()
    baseline_measurements_by_id = {
        str(row.get('id') or '').strip(): dict(row)
        for row in (baseline_snapshot.get('measurements') or [])
        if isinstance(row, dict) and str(row.get('id') or '').strip()
    }
    for remote_row in remote_measurements:
        remote_measurement_id = str(remote_row.get('id') or '').strip()
        if not remote_measurement_id:
            continue
        remote_image_id = str(remote_row.get('image_id') or '').strip()
        remote_image = remote_image_lookup.get(remote_image_id)
        if not remote_image:
            continue
        if not _is_spore_measurement_source_image(remote_image):
            continue
        if remote_image_id in tombstoned_remote_image_ids:
            continue
        local_measurement = local_measurements_by_cloud_id.get(remote_measurement_id)
        if local_measurement is None:
            continue
        # One decision per measurement (S4b): only a change on both sides,
        # or a difference without a baseline, is a conflict; a one-sided
        # change is sent or applied.
        decision = classify_measurement(
            local_measurement, remote_row, baseline_measurements_by_id.get(remote_measurement_id),
            cloud_image_id=str(local_measurement.get('image_cloud_id') or '').strip(),
        )
        if decision.action == MEASUREMENT_REVIEW:
            local_measurement_id = _safe_int(local_measurement.get('id'))
            if local_measurement_id > 0 and local_measurement_id not in seen_local_ids:
                seen_local_ids.add(local_measurement_id)
                measurement_conflict_ids.append(local_measurement_id)

    categories: list[str] = []
    if conflict_fields:
        categories.append('observation')
    if image_conflict_keys:
        categories.append('images')
    if measurement_conflict_ids:
        categories.append('measurements')
    if remote_removed_image_keys:
        categories.append('remote_removed_media')

    return ObservationPushConflictReport(
        has_conflict=bool(categories),
        categories=categories,
        field_labels=field_labels,
        measurement_conflict_ids=measurement_conflict_ids,
        image_conflict_keys=image_conflict_keys,
        remote_removed_image_keys=remote_removed_image_keys,
        conflict_fields=tuple(sorted(set(conflict_fields))),
    )


def _is_spore_measurement_source_image(image_row: dict | None) -> bool:
    row = dict(image_row or {})
    if not should_pull_cloud_image_to_desktop(row):
        return False
    if str(row.get('image_type') or '').strip().lower() == 'microscope':
        return True
    if _normalize_cloud_media_key(row.get('storage_path')):
        return True
    return _resolve_existing_local_image_asset_path(str(row.get('filepath') or '')) is not None


def _load_local_measurement_lookup(observation_id: int) -> tuple[dict[str, dict], dict[int, dict]]:
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    try:
        cursor.execute(
            '''
            SELECT
                m.*,
                i.cloud_id AS image_cloud_id
            FROM spore_measurements m
            JOIN images i ON i.id = m.image_id
            WHERE i.observation_id = ?
            ORDER BY m.id
            ''',
            (int(observation_id),),
        )
        rows = [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()
    by_cloud_id: dict[str, dict] = {}
    by_local_id: dict[int, dict] = {}
    for row in rows:
        local_id = _safe_int(row.get('id'))
        cloud_id = str(row.get('cloud_id') or '').strip()
        if local_id > 0:
            by_local_id[local_id] = row
        if cloud_id:
            by_cloud_id[cloud_id] = row
    return by_cloud_id, by_local_id
