"""Pure accepted-asymmetry helpers carried by the snapshot baseline.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S4 of the cloud-sync extraction.
"""

from __future__ import annotations

from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.reconciliation.compare import (
    MEASUREMENT_FIELDS,
    PHOTO_REVIEW_FIELDS,
    unchanged,
)
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_snapshot_value,
)


# Material-content fields of the accepted-asymmetry fingerprints: the one
# comparator's content lists without presentation (``sort_order``,
# ``gallery_rotation``), so an order tweak governed by the automatic
# presentation policy does not resurface an accepted one-sided media
# conflict, while every scientific field does. A fingerprint stored before
# these lists (fewer fields) no longer matches: the asymmetry returns to
# review, never the reverse.
_ASYMMETRY_MATERIAL_IMAGE_FIELDS = PHOTO_REVIEW_FIELDS
_ASYMMETRY_MATERIAL_MEASUREMENT_FIELDS = MEASUREMENT_FIELDS


def _asymmetry_fingerprint_local_image(row: dict | None) -> dict:
    """Material content fingerprint for a local-only accepted image.

    Excludes presentation-only fields (``gallery_rotation``, ``sort_order``)
    and every transport/storage/cache/derivative field (``filepath``,
    ``storage_path``, thumbnail keys, ...).
    """
    row = dict(row or {})
    return {
        field: _normalize_snapshot_value(row.get(field))
        for field in _ASYMMETRY_MATERIAL_IMAGE_FIELDS
    }


def _asymmetry_fingerprint_remote_image(row: dict | None) -> dict:
    row = dict(row or {})
    return {
        field: _normalize_snapshot_value(row.get(field))
        for field in _ASYMMETRY_MATERIAL_IMAGE_FIELDS
    }


def _asymmetry_fingerprint_local_measurement(row: dict | None) -> dict:
    """Content fingerprint for a local-only accepted measurement."""
    row = dict(row or {})
    fingerprint = {
        field: _normalize_snapshot_value(row.get(field))
        for field in _ASYMMETRY_MATERIAL_MEASUREMENT_FIELDS if field != 'image_id'
    }
    fingerprint['image_id'] = _safe_int(row.get('image_id')) or None
    return fingerprint


def _asymmetry_fingerprint_remote_measurement(row: dict | None) -> dict:
    row = dict(row or {})
    fingerprint = {
        field: _normalize_snapshot_value(row.get(field))
        for field in _ASYMMETRY_MATERIAL_MEASUREMENT_FIELDS if field != 'image_id'
    }
    fingerprint['image_id'] = str(row.get('image_id') or '').strip() or None
    return fingerprint


def _filter_accepted_one_sided_images(
    image_pairs: list[dict],
    accepted_asymmetry: dict | None,
    local_images_raw: list[dict],
    remote_images: list[dict],
) -> tuple[list[dict], set[tuple[int, str]]]:
    """Drop one-sided image pairs whose accepted-asymmetry fingerprint is unchanged.

    * Editing the retained item (change to any fingerprint field) resurfaces it.
    * A counterpart appearing on the other side means the pair is no longer
      truly one-sided; it goes back through normal identity matching and the
      acceptance no longer suppresses the pair.
    """
    if not isinstance(accepted_asymmetry, dict):
        return image_pairs, set()
    local_only_accepted = {
        _safe_int(entry.get('local_id')): entry
        for entry in accepted_asymmetry.get('local_only_images') or []
        if isinstance(entry, dict) and _safe_int(entry.get('local_id'))
    }
    cloud_only_accepted = {
        str(entry.get('cloud_id') or '').strip(): entry
        for entry in accepted_asymmetry.get('cloud_only_images') or []
        if isinstance(entry, dict) and str(entry.get('cloud_id') or '').strip()
    }
    local_row_by_id = {_safe_int(r.get('id')): r for r in local_images_raw or []
                       if _safe_int(r.get('id'))}
    remote_row_by_id = {str(r.get('id') or '').strip(): r for r in remote_images or []
                        if str(r.get('id') or '').strip()}
    kept: list[dict] = []
    dropped_ids: set[tuple[int, str]] = set()
    for pair in image_pairs:
        status = pair.get('status')
        if status == 'local_only':
            local_id = _safe_int((pair.get('local') or {}).get('local_id'))
            accepted = local_only_accepted.get(local_id)
            live_row = local_row_by_id.get(local_id)
            if accepted and live_row is not None:
                current_fp = _asymmetry_fingerprint_local_image(live_row)
                if unchanged(accepted.get('fingerprint'), current_fp):
                    dropped_ids.add((local_id, ''))
                    continue  # unchanged accepted → hide
        elif status == 'cloud_only':
            cloud_id = str((pair.get('remote') or {}).get('cloud_id') or '').strip()
            accepted = cloud_only_accepted.get(cloud_id)
            live_row = remote_row_by_id.get(cloud_id)
            if accepted and live_row is not None:
                current_fp = _asymmetry_fingerprint_remote_image(live_row)
                if unchanged(accepted.get('fingerprint'), current_fp):
                    dropped_ids.add((0, cloud_id))
                    continue
        kept.append(pair)
    return kept, dropped_ids


def _filter_accepted_one_sided_measurements(
    measurement_pairs: list[dict],
    accepted_asymmetry: dict | None,
    local_measurements_raw: list[dict],
    remote_measurements: list[dict],
) -> tuple[list[dict], set[tuple[int, str]]]:
    if not isinstance(accepted_asymmetry, dict):
        return measurement_pairs, set()
    local_only_accepted = {
        _safe_int(entry.get('local_id')): entry
        for entry in accepted_asymmetry.get('local_only_measurements') or []
        if isinstance(entry, dict) and _safe_int(entry.get('local_id'))
    }
    cloud_only_accepted = {
        str(entry.get('cloud_id') or '').strip(): entry
        for entry in accepted_asymmetry.get('cloud_only_measurements') or []
        if isinstance(entry, dict) and str(entry.get('cloud_id') or '').strip()
    }
    local_row_by_id = {_safe_int(r.get('id')): r for r in local_measurements_raw or []
                       if _safe_int(r.get('id'))}
    remote_row_by_id = {str(r.get('id') or '').strip(): r for r in remote_measurements or []
                        if str(r.get('id') or '').strip()}
    kept: list[dict] = []
    dropped_ids: set[tuple[int, str]] = set()
    for pair in measurement_pairs:
        status = pair.get('status')
        if status == 'local_only':
            local_id = _safe_int(pair.get('local_id'))
            accepted = local_only_accepted.get(local_id)
            live_row = local_row_by_id.get(local_id)
            if accepted and live_row is not None:
                current_fp = _asymmetry_fingerprint_local_measurement(live_row)
                if unchanged(accepted.get('fingerprint'), current_fp):
                    dropped_ids.add((local_id, ''))
                    continue
        elif status == 'cloud_only':
            cloud_id = str(pair.get('cloud_id') or '').strip()
            accepted = cloud_only_accepted.get(cloud_id)
            live_row = remote_row_by_id.get(cloud_id)
            if accepted and live_row is not None:
                current_fp = _asymmetry_fingerprint_remote_measurement(live_row)
                if unchanged(accepted.get('fingerprint'), current_fp):
                    dropped_ids.add((0, cloud_id))
                    continue
        kept.append(pair)
    return kept, dropped_ids
