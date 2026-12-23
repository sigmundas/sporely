"""The one comparator of synced values (redesign §2 V6, stage S1).

Every sync decision that asks "do these two values differ?" asks it here:
the push classifier and the photo and measurement three-way, the conflict
dialog, the identical-copy acknowledgement, plan drift checks, create and
no-op checks. Callers first project a row into its compare payload (the
``*_compare_payload`` / ``*_snapshot_payload`` builders: units, sample-field
spelling, local wall-clock capture time to a UTC instant); this module then
decides equality, one rule per field. No other sync module defines field
equality (``tests/test_compare_single_comparator.py``).

Rules:

* observation fields: exact, except timestamps (one instant), floats
  (relative 1e-9; coordinates absolute 1e-6, six decimals);
* photo fields: blank text is NULL (forms store ``''`` where the cloud holds
  NULL); the flag columns read NULL as false; ``captured_at`` is one
  instant; float columns are equal in the cloud's float8 text form (15
  significant digits), which is representation, not tolerance; other numbers
  are equal when numerically equal (``1`` and ``1.0``); everything else is
  compared as text, never parsed as a number (captions ``'0001'`` and
  ``'1'`` differ). With :class:`PhotoContext`, a no-baseline metadata-only
  anchor's cloud NULL ``captured_at`` is a fill, not a difference;
* measurement fields: geometry floats (relative and absolute 1e-9), the
  measurement type (``manual`` by default, case-insensitive), the measured
  instant, the gallery rotation (0 by default), identities as text.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone

from utils.cloud_sync_impl.reconciliation.values import (
    _OBSERVATION_FLOAT_FIELDS,
    _OBSERVATION_TIMESTAMP_FIELDS,
    _normalize_measurement_float_value,
    _normalize_measurement_identity_value,
    _normalize_measurement_int_value,
    _normalize_measurement_timestamp_value,
    _normalize_measurement_type_value,
    _normalize_observation_bool_value,
    _normalize_observation_float_value,
    _normalize_snapshot_value,
)

OBSERVATION = 'observation'
PHOTO = 'photo'
MEASUREMENT = 'measurement'
# ---------------------------------------------------------------------------
# Field sets: the synced content fields of a child row, one list per kind.
# ---------------------------------------------------------------------------

#: Every synced content field of a photo row: what a review decides, what
#: the push protects and adopts, what the identical-copy check compares.
PHOTO_FIELDS = (
    'notes', 'objective_name', 'measure_color', 'mount_medium', 'stain',
    'sample_type', 'sample_source', 'contrast', 'crop_mode', 'micro_category',
    'captured_at', 'sort_order', 'image_type', 'scale_microns_per_pixel',
    'resample_scale_factor', 'gps_source',
    'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
    'ai_crop_source_w', 'ai_crop_source_h', 'ai_crop_is_custom',
    'calibration_uuid',
)
#: Photo fields with an automatic presentation policy instead of a review row.
PHOTO_PRESENTATION_FIELDS = ('sort_order',)
#: The photo fields the conflict dialog shows as decisions: every content
#: field except presentation (a difference the dialog does not show can
#: never be decided, so the review would be stuck).
PHOTO_REVIEW_FIELDS = tuple(f for f in PHOTO_FIELDS if f not in PHOTO_PRESENTATION_FIELDS)

#: Every synced content field of a measurement row (the parent link
#: included). Identity (cloud id, ``sync_key``) is never content: a key is
#: immutable and a legacy cloud row has none. ``gallery_rotation`` is
#: presentation (as a photo's ``sort_order``): the push sends it with a
#: content change but no comparison decides on it.
MEASUREMENT_FIELDS = (
    'image_id', 'length_um', 'width_um', 'measurement_type',
    'p1_x', 'p1_y', 'p2_x', 'p2_y', 'p3_x', 'p3_y', 'p4_x', 'p4_y', 'measured_at',
)
MEASUREMENT_PRESENTATION_FIELDS = ('gallery_rotation',)
#: Media keys a measurement row carries (compared only where requested).
MEASUREMENT_MEDIA_FIELDS = ('image_key', 'thumb_key')

# ---------------------------------------------------------------------------
# Observation rule.
# ---------------------------------------------------------------------------

#: The registry's ``gps`` comparison: the point's coordinates, altitude and
#: accuracy (``reconciliation.fields``; a test pins the two lists together).
_COORDINATE_FIELDS = frozenset({'gps_latitude', 'gps_longitude', 'gps_altitude', 'gps_accuracy'})
_OBS_FLOAT_REL_TOL = 1e-9
_OBS_FLOAT_ABS_TOL = 1e-9
#: Coordinates: six decimal places.
COORDINATE_ABS_TOL = 1e-6


def _instant(value) -> str | None:
    """One canonical text for a timestamp: ``Z`` and ``+00:00`` agree.
    Unparseable text stays as it is (garbage compares deterministically)."""
    text = str(value or '').strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace('Z', '+00:00'))
    except ValueError:
        return text
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc)   # 11:00+01:00 is 10:00Z
    return parsed.isoformat()


def _coordinate(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def same_coordinate(left, right) -> bool:
    """NULL-safe coordinate equality within six decimal places."""
    a, b = _coordinate(left), _coordinate(right)
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=0.0, abs_tol=COORDINATE_ABS_TOL)


def same_point(left_lat, left_lon, right_lat, right_lon) -> bool:
    return same_coordinate(left_lat, right_lat) and same_coordinate(left_lon, right_lon)


def same_observation(field: str, left, right) -> bool:
    if field in _OBSERVATION_TIMESTAMP_FIELDS:
        return _instant(left) == _instant(right)
    if field in _COORDINATE_FIELDS:
        return same_coordinate(left, right)
    if field in _OBSERVATION_FLOAT_FIELDS:
        a = _normalize_observation_float_value(left)
        b = _normalize_observation_float_value(right)
        if a is None or b is None:
            return a == b
        return math.isclose(a, b, rel_tol=_OBS_FLOAT_REL_TOL, abs_tol=_OBS_FLOAT_ABS_TOL)
    return left == right


# ---------------------------------------------------------------------------
# Photo rule.
# ---------------------------------------------------------------------------

#: Every float8 column of a photo. A table read or a write's answer gives it
#: at 15 significant digits (DBL_DIG), the child inventory in full, so one
#: unchanged value arrives in two forms (0.12 and 0.11999999999999998).
_PHOTO_FLOAT_FIELDS = frozenset({
    'scale_microns_per_pixel', 'resample_scale_factor',
    'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
})
#: Boolean columns the desktop stores as 0/1 and the cloud may hold as NULL.
_PHOTO_FLAG_FIELDS = frozenset({'gps_source', 'ai_crop_is_custom'})


@dataclass(frozen=True)
class PhotoContext:
    """What changes the right answer for one photo pair.

    ``baseline_present``: the pair has a baseline row. ``local_is_anchor_source``:
    the local photo's bytes are not desired, so it is (or would be) a
    metadata-only anchor's source. ``remote_is_anchor``: the cloud row has no
    bytes (a metadata-only microscope row). A metadata-only anchor is created
    without ``captured_at``, so with no baseline its cloud NULL is a fill.
    """

    baseline_present: bool
    local_is_anchor_source: bool = False
    remote_is_anchor: bool = False


def _blank_to_none(value):
    if isinstance(value, str) and not value.strip():
        return None
    return value


def _float8(value) -> float | None:
    return float(f'{float(value):.15g}')


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _photo_values_same(field: str, left, right) -> bool:
    a, b = _blank_to_none(left), _blank_to_none(right)
    if field in _PHOTO_FLAG_FIELDS:
        return bool(_normalize_observation_bool_value(a, default=False)) == bool(
            _normalize_observation_bool_value(b, default=False))
    if a is None or b is None:
        return a is None and b is None
    if field == 'captured_at':
        return _instant(a) == _instant(b)
    if field in _PHOTO_FLOAT_FIELDS:
        try:
            return _float8(a) == _float8(b)
        except (TypeError, ValueError):
            return a == b
    if isinstance(a, int) and isinstance(b, int) and not isinstance(a, bool) and not isinstance(b, bool):
        return a == b                       # never through float (2**53 + 1)
    if _is_number(a) and _is_number(b):
        return float(a) == float(b)
    if isinstance(a, (dict, list, tuple)) or isinstance(b, (dict, list, tuple)):
        return _normalize_snapshot_value(a) == _normalize_snapshot_value(b)
    return a == b or str(a) == str(b)


def same_photo(field: str, left, right, *, context: PhotoContext | None = None) -> bool:
    """``left`` is the local (or earlier) value, ``right`` the cloud (or later)."""
    if _photo_values_same(field, left, right):
        return True
    return (
        context is not None
        and not context.baseline_present
        and field == 'captured_at'
        and _blank_to_none(right) is None and _blank_to_none(left) is not None
        and context.local_is_anchor_source and context.remote_is_anchor
    )


# ---------------------------------------------------------------------------
# Measurement rule.
# ---------------------------------------------------------------------------

_MEAS_FLOAT_FIELDS = frozenset({
    'length_um', 'width_um', 'p1_x', 'p1_y', 'p2_x', 'p2_y', 'p3_x', 'p3_y', 'p4_x', 'p4_y',
})
MEASUREMENT_FLOAT_REL_TOL = 1e-9
MEASUREMENT_FLOAT_ABS_TOL = 1e-9


def same_measurement(field: str, left, right) -> bool:
    if field in _MEAS_FLOAT_FIELDS:
        a = _normalize_measurement_float_value(left)
        b = _normalize_measurement_float_value(right)
        if a is None or b is None:
            return a is None and b is None
        return math.isclose(a, b, rel_tol=MEASUREMENT_FLOAT_REL_TOL, abs_tol=MEASUREMENT_FLOAT_ABS_TOL)
    if field == 'measurement_type':
        return _normalize_measurement_type_value(left) == _normalize_measurement_type_value(right)
    if field == 'measured_at':
        return _normalize_measurement_timestamp_value(left) == _normalize_measurement_timestamp_value(right)
    if field == 'gallery_rotation':
        return _normalize_measurement_int_value(left, default=0) == _normalize_measurement_int_value(right, default=0)
    if field in {'id', 'image_id', 'image_key', 'thumb_key'}:
        return _normalize_measurement_identity_value(left) == _normalize_measurement_identity_value(right)
    return _normalize_snapshot_value(left) == _normalize_snapshot_value(right)


# ---------------------------------------------------------------------------
# One entry point, and the row-level helpers built on it.
# ---------------------------------------------------------------------------

def same(kind: str, field: str, left, right, *, context: PhotoContext | None = None) -> bool:
    if kind == OBSERVATION:
        return same_observation(field, left, right)
    if kind == PHOTO:
        return same_photo(field, left, right, context=context)
    if kind == MEASUREMENT:
        return same_measurement(field, left, right)
    raise ValueError(f'unknown compare kind {kind!r}')


def differing(kind: str, fields, left: dict, right: dict, *,
              context: PhotoContext | None = None, missing_differs: bool = False) -> list[str]:
    """The fields of ``fields`` whose values differ. A field absent from one
    side is compared as NULL, or counts as different with ``missing_differs``
    (a read that lacks a column proves nothing)."""
    out = []
    for field in fields:
        if missing_differs and (field not in left or field not in right):
            out.append(field)
            continue
        if not same(kind, field, left.get(field), right.get(field), context=context):
            out.append(field)
    return out


def rows_same(kind: str, left: dict | None, right: dict | None) -> bool:
    """Two projections of one row taken at different times are the same row
    state: the same keys, each value equal under the field rule. Keys the
    projection adds for bookkeeping (``__local_id``, ``sync_key``) compare as
    text."""
    if left is None or right is None:
        return left is None and right is None
    if set(left) != set(right):
        return False
    return all(
        (str(left[key]) == str(right[key]) if left[key] is not None and right[key] is not None
         else left[key] is None and right[key] is None)
        if key.startswith('__') else same(kind, key, left[key], right[key])
        for key in left
    )


def unchanged(earlier, later) -> bool:
    """The drift rule: is a projection of one side taken later the same as
    the one taken earlier (a plan's reviewed state, an accepted asymmetry, a
    completed operation)? Any change of representation counts. Tolerances
    are for comparing two sides, never for staleness: they are not
    transitive, so a chain of small changes could each pass while the whole
    does not."""
    return earlier == later


@dataclass(frozen=True)
class FieldDiff:
    field: str
    local_changed: bool
    cloud_changed: bool


def diff(kind: str, fields, local: dict, base: dict | None, cloud: dict, *,
         context: PhotoContext | None = None) -> list[FieldDiff]:
    """Three-way: for every field where ``local`` and ``cloud`` differ, which
    side moved from ``base``. Without a base both sides count as changed."""
    out = []
    for field in fields:
        lv, cv = local.get(field), cloud.get(field)
        if same(kind, field, lv, cv, context=context):
            continue
        if base is None:
            out.append(FieldDiff(field, True, True))
            continue
        bv = base.get(field)
        out.append(FieldDiff(field, not same(kind, field, lv, bv), not same(kind, field, cv, bv)))
    return out
