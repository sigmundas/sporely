"""Pure measurement normalizers, compare payloads and change analysis.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S4 of the cloud-sync extraction.
"""

from __future__ import annotations

import json

from utils.r2_storage import media_variant_key

from utils.cloud_sync_impl.reconciliation.compare import (
    MEASUREMENT,
    MEASUREMENT_FIELDS,
    MEASUREMENT_MEDIA_FIELDS,
    differing,
)
from utils.cloud_sync_impl.common import _normalize_cloud_media_key
from utils.cloud_sync_impl.reconciliation.values import (  # noqa: F401  (re-export)
    _normalize_measurement_float_value,
    _normalize_measurement_identity_value,
    _normalize_measurement_int_value,
    _normalize_measurement_timestamp_value,
    _normalize_measurement_type_value,
    _normalize_snapshot_value,
    _normalize_sync_key_value,
    _parse_sync_timestamp,
)


def _measurement_compare_key(measurement_row: dict | None) -> str:
    row = dict(measurement_row or {})
    cloud_id = str(row.get('id') or '').strip()
    sync_key = _normalize_sync_key_value(row.get('sync_key'))
    image_id = str(row.get('image_id') or '').strip()
    if cloud_id:
        return f'cloud:{cloud_id}'
    if sync_key:
        return f'key:{sync_key}'
    if image_id:
        return f'image:{image_id}'
    return json.dumps(row, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def _measurement_compare_payload(
    measurement_row: dict | None,
    *,
    local: bool,
    cloud_image_id: str | None = None,
    include_media_keys: bool = False,
    image_storage_key: str | None = None,
) -> dict:
    row = dict(measurement_row or {})
    payload: dict = {}
    if local:
        payload['id'] = _normalize_measurement_identity_value(
            str(row.get('cloud_id') or '').strip() or row.get('id')
        )
        payload['sync_key'] = _normalize_sync_key_value(row.get('sync_key'))
        payload['image_id'] = _normalize_measurement_identity_value(
            cloud_image_id or str(row.get('image_cloud_id') or '').strip() or row.get('image_id')
        )
    else:
        payload['id'] = _normalize_measurement_identity_value(row.get('id'))
        payload['sync_key'] = _normalize_sync_key_value(row.get('sync_key'))
        payload['image_id'] = _normalize_measurement_identity_value(row.get('image_id'))

    payload['length_um'] = _normalize_measurement_float_value(row.get('length_um'))
    payload['width_um'] = _normalize_measurement_float_value(row.get('width_um'))
    payload['measurement_type'] = _normalize_measurement_type_value(row.get('measurement_type'))
    payload['gallery_rotation'] = _normalize_measurement_int_value(row.get('gallery_rotation'), default=0)
    payload['p1_x'] = _normalize_measurement_float_value(row.get('p1_x'))
    payload['p1_y'] = _normalize_measurement_float_value(row.get('p1_y'))
    payload['p2_x'] = _normalize_measurement_float_value(row.get('p2_x'))
    payload['p2_y'] = _normalize_measurement_float_value(row.get('p2_y'))
    payload['p3_x'] = _normalize_measurement_float_value(row.get('p3_x'))
    payload['p3_y'] = _normalize_measurement_float_value(row.get('p3_y'))
    payload['p4_x'] = _normalize_measurement_float_value(row.get('p4_x'))
    payload['p4_y'] = _normalize_measurement_float_value(row.get('p4_y'))
    payload['measured_at'] = _normalize_measurement_timestamp_value(row.get('measured_at'))
    if include_media_keys:
        if local:
            storage_key = _normalize_cloud_media_key(image_storage_key)
            payload['image_key'] = storage_key or None
            payload['thumb_key'] = media_variant_key(storage_key, 'thumb') if storage_key else None
        else:
            payload['image_key'] = _normalize_cloud_media_key(row.get('image_key')) or None
            payload['thumb_key'] = _normalize_cloud_media_key(row.get('thumb_key')) or None
    return payload


def _local_measurement_snapshot_payload(measurement_row: dict | None) -> dict:
    return _measurement_compare_payload(measurement_row, local=True)


def _remote_measurement_snapshot_payload(measurement_row: dict | None) -> dict:
    return _measurement_compare_payload(measurement_row, local=False)


def _baseline_measurement_compare_payload(record: dict | None) -> dict:
    return _measurement_compare_payload(record, local=False)


def _measurement_sync_payload(
    measurement_row: dict | None,
    *,
    local: bool,
    cloud_image_id: str | None = None,
    image_storage_key: str | None = None,
    include_media_keys: bool = False,
) -> dict:
    payload = _measurement_compare_payload(
        measurement_row,
        local=local,
        cloud_image_id=cloud_image_id,
        include_media_keys=include_media_keys,
        image_storage_key=image_storage_key,
    )
    # Identity is never content: a PATCH never sends a key, and a create
    # adds its own committed key.
    payload.pop('id', None)
    payload.pop('sync_key', None)
    return payload


def _measurement_compare_fields(include_media_keys: bool) -> tuple[str, ...]:
    return MEASUREMENT_FIELDS + (MEASUREMENT_MEDIA_FIELDS if include_media_keys else ())


def _measurement_payloads_match(
    local_row: dict | None,
    remote_row: dict | None,
    *,
    cloud_image_id: str | None = None,
    image_storage_key: str | None = None,
    include_media_keys: bool = False,
) -> bool:
    return not _measurement_push_diff_fields(
        local_row, remote_row, cloud_image_id=cloud_image_id,
        image_storage_key=image_storage_key, include_media_keys=include_media_keys,
    )


def _measurement_push_diff_fields(
    local_row: dict | None,
    remote_row: dict | None,
    *,
    cloud_image_id: str | None = None,
    image_storage_key: str | None = None,
    include_media_keys: bool = False,
) -> list[str]:
    local_payload = _measurement_sync_payload(
        local_row,
        local=True,
        cloud_image_id=cloud_image_id,
        image_storage_key=image_storage_key,
        include_media_keys=include_media_keys,
    )
    remote_payload = _measurement_sync_payload(
        remote_row,
        local=False,
        include_media_keys=include_media_keys,
    )
    return differing(
        MEASUREMENT, _measurement_compare_fields(include_media_keys), local_payload, remote_payload,
    )


def _analyze_measurement_changes(current_measurements: list[dict], baseline_measurements: list[dict]) -> dict:
    current = [dict(row or {}) for row in (current_measurements or [])]
    baseline = [dict(row or {}) for row in (baseline_measurements or [])]
    current_keys = [_measurement_compare_key(row) for row in current]
    baseline_keys = [_measurement_compare_key(row) for row in baseline]
    current_map = {_measurement_compare_key(row): row for row in current}
    baseline_map = {_measurement_compare_key(row): row for row in baseline}

    added_keys = [key for key in current_keys if key not in baseline_map]
    removed_keys = [key for key in baseline_keys if key not in current_map]
    shared_keys = [key for key in current_keys if key in baseline_map]
    changed_keys: list[str] = []
    for key in shared_keys:
        current_payload = _measurement_compare_payload(current_map[key], local=False)
        baseline_payload = _measurement_compare_payload(baseline_map[key], local=False)
        if differing(MEASUREMENT, MEASUREMENT_FIELDS, current_payload, baseline_payload):
            changed_keys.append(key)

    return {
        'added_keys': added_keys,
        'removed_keys': removed_keys,
        'changed_keys': changed_keys,
        'added': [current_map[key] for key in added_keys],
        'removed': [baseline_map[key] for key in removed_keys],
        'changed': bool(added_keys or removed_keys or changed_keys),
    }
