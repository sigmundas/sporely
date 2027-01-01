"""One decision per linked photo (desktop sync executor redesign §3.3, S4).

The pure half of per-row child reconciliation: the local row, the cloud
row and the row's own acknowledged baseline, compared by the one comparator
(:mod:`reconciliation.compare`), give exactly one decision:

* ``none``   — nothing differs (or both sides made the same change);
* ``send``   — only this desktop changed it (or, without a baseline, a cloud
  NULL the context reads as a fill);
* ``apply``  — only the cloud changed it;
* ``review`` — both sides changed it, in any fields (owner decision
  2026-12-17: no automatic photo merge), or it has no baseline and the
  sides differ.

``sort_order`` is presentation (``compare.PHOTO_PRESENTATION_FIELDS``): it
never opens a review; a one-sided change of it is sent or applied, and when
both sides moved it the cloud's order is applied.

It sits below the push preflight (which classifies with it) and the writer
(``reconcile_child``, which acts on it). The local projection
(``_local_image_snapshot_payload``) lives here for the same reason.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from database.models import CalibrationDB

import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.exif import _captured_at_is_pull_injected
from utils.cloud_sync_impl.image_payloads import (
    _apply_pushed_sample_fields,
    _is_metadata_only_anchor_row,
    _preserve_unedited_remote_image_values,
    _remote_image_payload,
)
from utils.cloud_sync_impl.image_policy import _local_image_is_metadata_only_anchor_source
from utils.cloud_sync_impl.reconciliation.calibrations import _normalize_calibration_uuid
from utils.cloud_sync_impl.reconciliation.images import _image_metadata_payload
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_image_captured_at_for_cloud,
    _normalize_snapshot_value,
)


def _local_image_snapshot_payload(image_row: dict | None) -> dict:
    row = dict(image_row or {})
    payload = {
        'id': _normalize_snapshot_value(str(row.get('cloud_id') or '').strip() or None),
        'sort_order': _normalize_snapshot_value(row.get('sort_order')),
        'image_type': _normalize_snapshot_value(row.get('image_type')),
        'micro_category': _normalize_snapshot_value(row.get('micro_category')),
        'captured_at': _normalize_image_captured_at_for_cloud(
            row.get('captured_at'), local=True
        ),
        'calibration_uuid': _normalize_snapshot_value(_image_calibration_uuid(row)),
        'objective_name': _normalize_snapshot_value(row.get('objective_name')),
        'scale_microns_per_pixel': _normalize_snapshot_value(row.get('scale_microns_per_pixel')),
        'resample_scale_factor': _normalize_snapshot_value(row.get('resample_scale_factor')),
        'mount_medium': _normalize_snapshot_value(row.get('mount_medium')),
        'stain': _normalize_snapshot_value(row.get('stain')),
        'sample_type': _normalize_snapshot_value(row.get('sample_type')),
        'sample_source': _normalize_snapshot_value(row.get('sample_source')),
        'contrast': _normalize_snapshot_value(row.get('contrast')),
        'measure_color': _normalize_snapshot_value(row.get('measure_color')),
        'crop_mode': _normalize_snapshot_value(row.get('crop_mode')),
        'notes': _normalize_snapshot_value(row.get('notes')),
        'gps_source': _normalize_snapshot_value(
            None if row.get('gps_source') is None else bool(row.get('gps_source'))
        ),
        'storage_path': None,
        'original_filename': _normalize_snapshot_value(
            Path(str(row.get('filepath') or '')).name or None
        ),
        'ai_crop_x1': _normalize_snapshot_value(row.get('ai_crop_x1')),
        'ai_crop_y1': _normalize_snapshot_value(row.get('ai_crop_y1')),
        'ai_crop_x2': _normalize_snapshot_value(row.get('ai_crop_x2')),
        'ai_crop_y2': _normalize_snapshot_value(row.get('ai_crop_y2')),
        'ai_crop_source_w': _normalize_snapshot_value(row.get('ai_crop_source_w')),
        'ai_crop_source_h': _normalize_snapshot_value(row.get('ai_crop_source_h')),
        'ai_crop_is_custom': _normalize_snapshot_value(
            None if row.get('ai_crop_is_custom') is None else bool(row.get('ai_crop_is_custom'))
        ),
    }
    return payload



def _image_calibration_uuid(image_row: dict | None) -> str | None:
    row = dict(image_row or {})
    uuid_value = _normalize_calibration_uuid(row.get('calibration_uuid'))
    if uuid_value:
        return uuid_value

    calibration_id = _safe_int(row.get('calibration_id'))
    if calibration_id <= 0:
        return None

    try:
        calibration = CalibrationDB.get_calibration(calibration_id)
    except Exception:
        return None
    if not calibration:
        return None
    return _normalize_calibration_uuid(calibration.get('calibration_uuid'))



NONE, SEND, APPLY, REVIEW = 'none', 'send', 'apply', 'review'
_ORDER = 'sort_order'


@dataclass(frozen=True)
class PhotoDecision:
    action: str
    fields: tuple[str, ...] = ()        # the differing content fields (review fields)
    order: str = NONE                   # NONE, SEND or APPLY for sort_order
    reason: str = ''


def _projections(img: dict, remote_row: dict, baseline_row: dict | None) -> tuple[dict, dict, dict | None]:
    """The three sides of one photo in the cloud's representation: what the
    push would send (blank text over NULL and a pull-injected capture time
    are not local edits), the cloud row, the baseline row."""
    remote_meta = _image_metadata_payload(_remote_image_payload(remote_row))
    base_meta = None if baseline_row is None else _image_metadata_payload(_remote_image_payload(baseline_row))
    local_meta = _image_metadata_payload(_local_image_snapshot_payload(img))
    reference = base_meta if base_meta is not None else remote_meta
    _preserve_unedited_remote_image_values(
        local_meta, img, reference, captured_at_pull_injected=_captured_at_is_pull_injected(img),
    )
    for key in set(reference) - set(local_meta):
        local_meta[key] = reference[key]
    _apply_pushed_sample_fields(local_meta, img)
    for meta in (remote_meta, base_meta):
        if meta is not None:
            _apply_pushed_sample_fields(meta, dict(meta))
    return local_meta, remote_meta, base_meta


def _order_decision(img: dict, remote_row: dict, baseline_row: dict | None) -> str:
    local = img.get(_ORDER)
    cloud = (remote_row or {}).get(_ORDER)
    if compare.same_photo(_ORDER, local, cloud):
        return NONE
    if baseline_row is None:
        return APPLY
    base = baseline_row.get(_ORDER)
    if compare.same_photo(_ORDER, cloud, base):
        return SEND
    return APPLY        # the cloud moved it (alone or with this desktop): its order


def classify_photo(img: dict, remote_row: dict, baseline_row: dict | None) -> PhotoDecision:
    """The one decision for a linked photo (module docstring)."""
    local, cloud, base = _projections(dict(img or {}), dict(remote_row or {}), baseline_row)
    order = _order_decision(dict(img or {}), dict(remote_row or {}), baseline_row)
    # A column the read did not return proves nothing about the cloud: it is
    # taken as unchanged (the baseline's value, else this desktop's).
    for key in compare.PHOTO_REVIEW_FIELDS:
        if key in cloud and key not in (remote_row or {}):
            cloud[key] = (base if base is not None else local).get(key)
    keys = [key for key in compare.PHOTO_REVIEW_FIELDS if key in local and key in cloud]
    if base is None:
        context = compare.PhotoContext(
            baseline_present=False,
            local_is_anchor_source=_local_image_is_metadata_only_anchor_source(img),
            remote_is_anchor=_is_metadata_only_anchor_row(remote_row),
        )
        differing = tuple(compare.differing(compare.PHOTO, keys, local, cloud, context=context))
        if differing:
            return PhotoDecision(REVIEW, differing, NONE, 'no_baseline')
        # A difference the context reads as a fill (a metadata-only anchor
        # created without ``captured_at``): this desktop's value fills it.
        fills = tuple(compare.differing(compare.PHOTO, keys, local, cloud))
        return PhotoDecision(SEND if fills else NONE, fills, order)
    differing = tuple(compare.differing(compare.PHOTO, keys, local, cloud))
    if not differing:
        return PhotoDecision(NONE, (), order)
    local_changed = bool(compare.differing(compare.PHOTO, [k for k in keys if k in base], local, base))
    cloud_changed = bool(compare.differing(compare.PHOTO, [k for k in keys if k in base], cloud, base))
    if local_changed and cloud_changed:
        return PhotoDecision(REVIEW, differing, NONE, 'both_changed')
    if local_changed:
        return PhotoDecision(SEND, differing, order)
    return PhotoDecision(APPLY, differing, order)
