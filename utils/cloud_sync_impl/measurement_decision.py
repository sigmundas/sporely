"""One decision per linked spore measurement (redesign §3.3, stage S4b).

The pure half of a measurement's per-row reconciliation, as
:mod:`photo_decision` is for a photo: the local row, the cloud row and the
row's own acknowledged baseline (``child_sync_baselines``), compared by the
one comparator over ``compare.MEASUREMENT_FIELDS``, give exactly one
decision (``none``, ``send``, ``apply`` or ``review``). A measurement
changed on both sides, in any fields, or one without a baseline whose sides
differ, is one review of that measurement. ``gallery_rotation`` is
presentation: it never decides (a pull keeps the desktop's value).

The parent link (``image_id``) is compared in the cloud's terms: the local
row's parent is its photo's cloud id, never the cloud row's own parent.
"""

from __future__ import annotations

from dataclasses import dataclass

import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.reconciliation.measurements import _measurement_sync_payload

#: The decision values (the same strings as ``photo_decision``'s).
MEASUREMENT_NONE, MEASUREMENT_SEND, MEASUREMENT_APPLY, MEASUREMENT_REVIEW = 'none', 'send', 'apply', 'review'


@dataclass(frozen=True)
class MeasurementDecision:
    action: str
    fields: tuple[str, ...] = ()        # the differing content fields
    reason: str = ''


def measurement_projection(row: dict | None, *, local: bool, cloud_image_id: str | None = None) -> dict:
    """A measurement in the cloud's representation (content and
    presentation, no identity). ``cloud_image_id``: the local row's parent
    photo's cloud id (local rows only)."""
    payload = _measurement_sync_payload(
        dict(row or {}), local=local, cloud_image_id=cloud_image_id if local else None,
    )
    if local and not str(cloud_image_id or '').strip():
        payload['image_id'] = None
    return payload


def classify_measurement(local_row: dict, remote_row: dict, baseline_row: dict | None, *,
                         cloud_image_id: str) -> MeasurementDecision:
    """The one decision for a linked measurement (module docstring)."""
    local = measurement_projection(local_row, local=True, cloud_image_id=cloud_image_id)
    cloud = measurement_projection(remote_row, local=False)
    keys = list(compare.MEASUREMENT_FIELDS)
    differing = tuple(compare.differing(compare.MEASUREMENT, keys, local, cloud))
    if not differing:
        return MeasurementDecision(MEASUREMENT_NONE)
    if baseline_row is None:
        return MeasurementDecision(MEASUREMENT_REVIEW, differing, 'no_baseline')
    base = measurement_projection(baseline_row, local=False)
    local_changed = bool(compare.differing(compare.MEASUREMENT, keys, local, base))
    cloud_changed = bool(compare.differing(compare.MEASUREMENT, keys, cloud, base))
    if local_changed and cloud_changed:
        return MeasurementDecision(MEASUREMENT_REVIEW, differing, 'both_changed')
    if local_changed:
        return MeasurementDecision(MEASUREMENT_SEND, differing)
    return MeasurementDecision(MEASUREMENT_APPLY, differing)
