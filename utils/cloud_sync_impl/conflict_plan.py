"""Conflict-plan model: the comparison's fingerprints (the dialog's
``plan_baseline``), the plan's identity and field-item validation, and the
accepted asymmetry a plan's keep-only choices record.

Read-only model code. A plan is applied as a local rebase
(``resolution.apply_resolution``, stage R4); the retry, drift and
expected-state machinery of the old executor is gone with it.
"""

from __future__ import annotations


from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.errors import CloudSyncError
from utils.cloud_sync_impl.image_payloads import _remote_image_payload
from utils.cloud_sync_impl.preflight import _local_image_snapshot_payload
from utils.cloud_sync_impl.push_payloads import _observation_compare_payload
from utils.cloud_sync_impl.reconciliation.asymmetry import (
    _asymmetry_fingerprint_local_image,
    _asymmetry_fingerprint_local_measurement,
    _asymmetry_fingerprint_remote_image,
    _asymmetry_fingerprint_remote_measurement,
)
from utils.cloud_sync_impl.reconciliation.fields import executor_may_write
from utils.cloud_sync_impl.reconciliation.location_provenance import (
    LOCATION_CLOUD_ONLY_BUNDLE_FIELDS,
    LOCATION_PROVENANCE_FIELDS,
    provenance_pair,
    row_carries_provenance,
)
from utils.cloud_sync_impl.reconciliation.measurements import (
    _local_measurement_snapshot_payload,
    _remote_measurement_snapshot_payload,
)
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_observation_float_value,
    _normalize_sync_key_value,
)


def _conflict_plan_local_observation_fingerprint(record: dict | None) -> dict:
    """Normalized local observation fingerprint used for drift detection.

    Includes the local location pair: it is a member of the coordinate
    bundle the review resolves, so a change to it after review is drift.
    """
    payload = _observation_compare_payload(record or {}, local=True)
    payload.update(zip(LOCATION_PROVENANCE_FIELDS, provenance_pair(record)))
    return payload


def _conflict_plan_remote_observation_fingerprint(record: dict | None) -> dict:
    """Cloud fingerprint, with the cloud-only coordinate-bundle members.

    The pair, altitude and accuracy are included when the cloud row carries
    them (a target without the columns fingerprints stably without them).
    """
    row = record or {}
    payload = _observation_compare_payload(row, local=False)
    if row_carries_provenance(row):
        payload.update(zip(LOCATION_PROVENANCE_FIELDS, provenance_pair(row)))
    for field in LOCATION_CLOUD_ONLY_BUNDLE_FIELDS:
        if field in row:
            payload[field] = _normalize_observation_float_value(row.get(field))
    return payload


def _conflict_plan_local_image_fingerprint(row: dict | None) -> dict:
    payload = _local_image_snapshot_payload(row or {})
    payload['sync_key'] = _normalize_sync_key_value((row or {}).get('sync_key'))
    payload['__local_id'] = _safe_int((row or {}).get('id'))
    payload['__cloud_id'] = str((row or {}).get('cloud_id') or '').strip() or None
    return payload


def _conflict_plan_remote_image_fingerprint(row: dict | None) -> dict:
    payload = _remote_image_payload(row or {})
    payload['__cloud_id'] = str((row or {}).get('id') or '').strip() or None
    return payload


def _conflict_plan_local_measurement_fingerprint(row: dict | None) -> dict:
    payload = _local_measurement_snapshot_payload(row or {})
    payload['__local_id'] = _safe_int((row or {}).get('id'))
    payload['__cloud_id'] = str((row or {}).get('cloud_id') or '').strip() or None
    return payload


def _conflict_plan_remote_measurement_fingerprint(row: dict | None) -> dict:
    payload = _remote_measurement_snapshot_payload(row or {})
    payload['__cloud_id'] = str((row or {}).get('id') or '').strip() or None
    return payload


def build_conflict_plan_baseline(
    *,
    local_obs: dict | None,
    remote_obs: dict | None,
    local_images: list[dict],
    remote_images: list[dict],
    local_measurements: list[dict],
    remote_measurements: list[dict],
) -> dict:
    """Deterministic baseline fingerprint returned inside get_conflict_detail.

    The dialog echoes this back inside the plan under ``baseline`` so that
    ``resolve_conflict_plan`` can prove the reviewed state still matches the
    live state before any write occurs.
    """
    return {
        'schema_version': _CONFLICT_PLAN_BASELINE_SCHEMA_VERSION,
        'local_observation': _conflict_plan_local_observation_fingerprint(local_obs),
        'remote_observation': _conflict_plan_remote_observation_fingerprint(remote_obs),
        'local_images': [
            _conflict_plan_local_image_fingerprint(row) for row in (local_images or [])
        ],
        'remote_images': [
            _conflict_plan_remote_image_fingerprint(row) for row in (remote_images or [])
        ],
        'local_measurements': [
            _conflict_plan_local_measurement_fingerprint(row)
            for row in (local_measurements or [])
        ],
        'remote_measurements': [
            _conflict_plan_remote_measurement_fingerprint(row)
            for row in (remote_measurements or [])
        ],
    }


_CONFLICT_PLAN_BASELINE_SCHEMA_VERSION = 1


def _sync_key_pairing_conflict(
    local_row: dict | None,
    remote_row: dict | None,
    *,
    local_rows: list[dict] | None,
    remote_rows: list[dict] | None,
) -> str:
    """Why a reviewed (local, cloud) pair contradicts the rows' ``sync_key``s, or ``''``.

    A key either side carries must not pair it with a different row on the
    other side. Keys of a cloud-linked pair may legitimately differ (a row
    created before keys, or linked from an older import), so differing keys
    alone are no conflict.
    """
    local_key = _normalize_sync_key_value((local_row or {}).get('sync_key'))
    remote_key = _normalize_sync_key_value((remote_row or {}).get('sync_key'))
    local_id = _safe_int((local_row or {}).get('id'))
    remote_id = str((remote_row or {}).get('id') or '').strip()
    if local_key:
        for row in remote_rows or []:
            other_id = str(row.get('id') or '').strip()
            if other_id and other_id != remote_id and _normalize_sync_key_value(row.get('sync_key')) == local_key:
                return f'disagree: the local row\'s sync key belongs to cloud row {other_id}'
    if remote_key:
        for row in local_rows or []:
            other_id = _safe_int(row.get('id'))
            if other_id and other_id != local_id and _normalize_sync_key_value(row.get('sync_key')) == remote_key:
                return f'disagree: the cloud row\'s sync key belongs to local row {other_id}'
    return ''


def _validate_plan_identity_state(
    *,
    local_images: list[dict],
    remote_images: list[dict],
    local_measurements: list[dict],
    remote_measurements: list[dict],
    items: list[dict],
) -> None:
    """Refuse ambiguous or contradictory identity — resolver-side belt-and-braces."""
    # duplicate local cloud_ids
    local_cloud_id_counts: dict[str, int] = {}
    for row in local_images or []:
        cid = str(row.get('cloud_id') or '').strip()
        if cid:
            local_cloud_id_counts[cid] = local_cloud_id_counts.get(cid, 0) + 1
    for cid, count in local_cloud_id_counts.items():
        if count > 1:
            raise CloudSyncError(
                f'Image identity conflict: multiple local images share cloud ID {cid}'
            )
    # contradictory cross-references for every affected image: a sync_key
    # both sides carry must pair the same rows the reviewed link pairs.
    local_by_cloud = {
        str(row.get('cloud_id') or '').strip(): row
        for row in local_images or []
        if str(row.get('cloud_id') or '').strip()
    }
    remote_by_cloud = {
        str(row.get('id') or '').strip(): row
        for row in remote_images or []
        if str(row.get('id') or '').strip()
    }
    local_by_local = {
        _safe_int(row.get('id')): row
        for row in local_images or []
        if _safe_int(row.get('id'))
    }
    for item in items:
        if item.get('kind') not in {'image', 'image_metadata', 'measurement'}:
            continue
        local_id = _safe_int(item.get('local_id')) or None
        cloud_id = str(item.get('cloud_id') or '').strip() or None
        if item.get('kind') in {'image', 'image_metadata'} and local_id and cloud_id:
            conflict = _sync_key_pairing_conflict(
                local_by_local.get(local_id), remote_by_cloud.get(cloud_id),
                local_rows=local_images, remote_rows=remote_images,
            )
            if conflict:
                raise CloudSyncError(
                    f'Image identity conflict: local image {local_id} and cloud image '
                    f'{cloud_id} {conflict}'
                )
    # ── Measurement identity guards (A2) ──────────────────────────────────
    # 1. duplicate local measurement cloud_ids
    local_meas_cloud_counts: dict[str, int] = {}
    for row in local_measurements or []:
        cid = str(row.get('cloud_id') or '').strip()
        if cid:
            local_meas_cloud_counts[cid] = local_meas_cloud_counts.get(cid, 0) + 1
    for cid, count in local_meas_cloud_counts.items():
        if count > 1:
            raise CloudSyncError(
                f'Measurement identity conflict: multiple local measurements share cloud ID {cid}. '
                'Refresh the comparison and repair the link before applying.'
            )
    # 3. cross-referenced measurement contradiction (a shared sync_key)
    local_meas_by_cloud = {
        str(row.get('cloud_id') or '').strip(): row
        for row in local_measurements or []
        if str(row.get('cloud_id') or '').strip()
    }
    remote_meas_by_cloud = {
        str(row.get('id') or '').strip(): row
        for row in remote_measurements or []
        if str(row.get('id') or '').strip()
    }
    local_meas_by_local = {
        _safe_int(row.get('id')): row
        for row in local_measurements or []
        if _safe_int(row.get('id'))
    }
    for item in items:
        if item.get('kind') != 'measurement':
            continue
        local_id = _safe_int(item.get('local_id')) or None
        cloud_id = str(item.get('cloud_id') or '').strip() or None
        side = item.get('side')
        # 4. missing local target
        if side in {'matched', 'local_only'} and local_id and local_id not in local_meas_by_local:
            raise CloudSyncError(
                f'Measurement identity conflict: local measurement {local_id} no longer exists. '
                'Refresh the comparison before applying.'
            )
        # 5. missing cloud target
        if side in {'matched', 'cloud_only'} and cloud_id and cloud_id not in remote_meas_by_cloud:
            raise CloudSyncError(
                f'Measurement identity conflict: cloud measurement {cloud_id} no longer exists. '
                'Refresh the comparison before applying.'
            )
        # 6. cross-referenced contradiction for matched measurements
        if side == 'matched' and local_id and cloud_id:
            conflict = _sync_key_pairing_conflict(
                local_meas_by_local.get(local_id), remote_meas_by_cloud.get(cloud_id),
                local_rows=local_measurements, remote_rows=remote_measurements,
            )
            if conflict:
                raise CloudSyncError(
                    f'Measurement identity conflict: local measurement {local_id} and '
                    f'cloud measurement {cloud_id} {conflict}. '
                    'Refresh the comparison before applying.'
                )
        # 7. measurement moved to a different image after review
        if side == 'matched' and local_id:
            local_row = local_meas_by_local.get(local_id)
            reviewed_local_image = _safe_int(item.get('local_image_id')) or None
            if local_row is not None and reviewed_local_image:
                current_image = _safe_int(local_row.get('image_id'))
                if current_image and current_image != reviewed_local_image:
                    raise CloudSyncError(
                        f'Measurement identity conflict: local measurement {local_id} '
                        f'now belongs to image {current_image}, not {reviewed_local_image}. '
                        'Refresh the comparison before applying.'
                    )
        if side == 'matched' and cloud_id:
            remote_row = remote_meas_by_cloud.get(cloud_id)
            reviewed_cloud_image = str(item.get('cloud_image_id') or '').strip() or None
            if remote_row is not None and reviewed_cloud_image:
                current_image = str(remote_row.get('image_id') or '').strip()
                if current_image and current_image != reviewed_cloud_image:
                    raise CloudSyncError(
                        f'Measurement identity conflict: cloud measurement {cloud_id} '
                        f'now belongs to image {current_image}, not {reviewed_cloud_image}. '
                        'Refresh the comparison before applying.'
                    )
        # 8. owning image not among the authoritative paired images
        image_local = _safe_int(item.get('local_image_id')) or None
        image_cloud = str(item.get('cloud_image_id') or '').strip() or None
        if image_local:
            if image_local not in {_safe_int(row.get('id'))
                                   for row in local_images or [] if _safe_int(row.get('id'))}:
                raise CloudSyncError(
                    f'Measurement identity conflict: local image {image_local} no longer exists. '
                    'Refresh the comparison before applying.'
                )
        if image_cloud:
            if image_cloud not in {str(row.get('id') or '').strip()
                                    for row in remote_images or [] if str(row.get('id') or '').strip()}:
                raise CloudSyncError(
                    f'Measurement identity conflict: cloud image {image_cloud} no longer exists. '
                    'Refresh the comparison before applying.'
                )
        # 9. matched measurement whose reviewed owning-image pair is not itself authoritative
        if side == 'matched' and image_local and image_cloud:
            authoritative_pairs = {
                (_safe_int(lrow.get('id')), str(rrow.get('id') or '').strip())
                for lrow in local_images or []
                for rrow in remote_images or []
                if _safe_int(lrow.get('id'))
                and str(rrow.get('id') or '').strip()
                and (
                    str(lrow.get('cloud_id') or '').strip() == str(rrow.get('id') or '').strip()
                    # An unlinked image pairs with the cloud row carrying its key.
                    or (
                        not str(lrow.get('cloud_id') or '').strip()
                        and _normalize_sync_key_value(lrow.get('sync_key'))
                        and _normalize_sync_key_value(lrow.get('sync_key'))
                        == _normalize_sync_key_value(rrow.get('sync_key'))
                    )
                )
            }
            if (image_local, image_cloud) not in authoritative_pairs:
                raise CloudSyncError(
                    f'Measurement identity conflict: reviewed owning images '
                    f'(local {image_local}, cloud {image_cloud}) are not the authoritative '
                    'paired images. Refresh the comparison and repair the link before applying.'
                )
        # 10. ambiguous plan identity
        if side == 'matched' and not (local_id and cloud_id):
            raise CloudSyncError(
                'Measurement identity conflict: matched-measurement plan item is missing '
                'one of local_id or cloud_id. Refresh the comparison before applying.'
            )


def _validate_plan_field_items(items: list[dict]) -> None:
    """Refuse a plan whose ``field`` item decides a field the executor may not write.

    Only fields the registry marks executor-writable can be decided: a
    preserve-only field (``region_id``), a location-bundle member that moves
    only with its coordinates, a cloud-only, server-owned or unknown column
    would otherwise be PATCHed as a value. Checked before anything is written.
    """
    refused = sorted({
        str(item.get('field') or '').strip()
        for item in items or []
        if isinstance(item, dict)
        and item.get('kind') == 'field'
        and item.get('choice') in ('local', 'cloud')
        and not executor_may_write(str(item.get('field') or '').strip())
    })
    if refused:
        raise CloudSyncError(
            'Conflict plan decides fields that cannot be resolved one by one: '
            + ', '.join(name or '(blank)' for name in refused)
        )
    # A D0 unit is decided whole (the identity, the AI selection, the
    # assessment, the point): its members never come from different sides.
    from utils.cloud_sync_impl.observation_save_push import field_unit

    sides_by_unit: dict[str, set[str]] = {}
    for item in items or []:
        if not isinstance(item, dict) or item.get('kind') != 'field' or item.get('choice') not in ('local', 'cloud'):
            continue
        unit = field_unit(str(item.get('field') or '').strip())
        if unit is not None:
            sides_by_unit.setdefault(unit, set()).add(str(item['choice']))
    split = sorted(unit for unit, sides in sides_by_unit.items() if len(sides) > 1)
    if split:
        raise CloudSyncError(
            'The fields of one group must be resolved from the same side ('
            + ', '.join(split) + '). Refresh the comparison before applying.'
        )


# ── Full material expected-after fingerprints (Turn-B final Fix 1) ───────────
# Presentation-only fields (``gallery_rotation``, ``sort_order``) and every
# transport/storage/cache field are intentionally excluded so that a purely
# nonmaterial change between attempts does NOT abort a legitimate retry.

def _build_accepted_asymmetry_from_plan(
    items: list[dict],
    *,
    local_images: list[dict],
    remote_images: list[dict],
    local_measurements: list[dict],
    remote_measurements: list[dict],
) -> dict:
    """Turn each ``keep_*`` item into a durable accepted-asymmetry entry.

    Only items whose stable identity still resolves to a live row on the
    named side are recorded; a keep-only choice against a phantom row is
    ignored so we never invent acceptance.
    """
    accepted = {
        'local_only_images': [],
        'cloud_only_images': [],
        'local_only_measurements': [],
        'cloud_only_measurements': [],
    }
    local_image_by_id = {_safe_int(r.get('id')): r for r in local_images
                         if _safe_int(r.get('id'))}
    remote_image_by_id = {str(r.get('id') or '').strip(): r for r in remote_images
                          if str(r.get('id') or '').strip()}
    local_meas_by_id = {_safe_int(r.get('id')): r for r in local_measurements
                        if _safe_int(r.get('id'))}
    remote_meas_by_id = {str(r.get('id') or '').strip(): r for r in remote_measurements
                         if str(r.get('id') or '').strip()}
    for item in items:
        kind = item.get('kind')
        choice = item.get('choice')
        if kind == 'image' and choice == 'keep_local':
            local_id = _safe_int(item.get('local_id'))
            row = local_image_by_id.get(local_id)
            if row is None:
                continue
            accepted['local_only_images'].append({
                'side': 'local_only', 'kind': 'image',
                'local_id': local_id, 'cloud_id': None,
                'owning_local_image_id': None, 'owning_cloud_image_id': None,
                'fingerprint': _asymmetry_fingerprint_local_image(row),
                'accepted_at': _iso_timestamp_now(),
                'choice': 'keep_local',
            })
        elif kind == 'image' and choice == 'keep_cloud':
            cloud_id = str(item.get('cloud_id') or '').strip()
            row = remote_image_by_id.get(cloud_id)
            if row is None:
                continue
            accepted['cloud_only_images'].append({
                'side': 'cloud_only', 'kind': 'image',
                'local_id': None, 'cloud_id': cloud_id,
                'owning_local_image_id': None, 'owning_cloud_image_id': None,
                'fingerprint': _asymmetry_fingerprint_remote_image(row),
                'accepted_at': _iso_timestamp_now(),
                'choice': 'keep_cloud',
            })
        elif kind == 'measurement' and choice == 'keep_local':
            local_id = _safe_int(item.get('local_id'))
            row = local_meas_by_id.get(local_id)
            if row is None:
                continue
            accepted['local_only_measurements'].append({
                'side': 'local_only', 'kind': 'measurement',
                'local_id': local_id, 'cloud_id': None,
                'owning_local_image_id': _safe_int(row.get('image_id')) or None,
                'owning_cloud_image_id': None,
                'fingerprint': _asymmetry_fingerprint_local_measurement(row),
                'accepted_at': _iso_timestamp_now(),
                'choice': 'keep_local',
            })
        elif kind == 'measurement' and choice == 'keep_cloud':
            cloud_id = str(item.get('cloud_id') or '').strip()
            row = remote_meas_by_id.get(cloud_id)
            if row is None:
                continue
            accepted['cloud_only_measurements'].append({
                'side': 'cloud_only', 'kind': 'measurement',
                'local_id': None, 'cloud_id': cloud_id,
                'owning_local_image_id': None,
                'owning_cloud_image_id': str(row.get('image_id') or '').strip() or None,
                'fingerprint': _asymmetry_fingerprint_remote_measurement(row),
                'accepted_at': _iso_timestamp_now(),
                'choice': 'keep_cloud',
            })
    return accepted


def _iso_timestamp_now() -> str:
    """UTC timestamp for accepted_at diagnostics.  Never used as identity."""
    try:
        from datetime import datetime, timezone
        return datetime.now(tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    except Exception:
        return ''

