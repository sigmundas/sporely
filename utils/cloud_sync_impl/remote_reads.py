"""Grouping cloud measurements by their photo's observation.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S3 of the cloud-sync extraction.
"""

from __future__ import annotations


def _group_remote_measurements_by_observation(
    remote_images: list[dict] | None,
    remote_measurements: list[dict] | None,
) -> dict[str, list[dict]]:
    image_to_obs: dict[str, str] = {}
    for image_row in (remote_images or []):
        cloud_image_id = str(image_row.get('id') or '').strip()
        cloud_obs_id = str(image_row.get('observation_id') or '').strip()
        if cloud_image_id and cloud_obs_id:
            image_to_obs[cloud_image_id] = cloud_obs_id
    grouped: dict[str, list[dict]] = {}
    for measurement_row in (remote_measurements or []):
        cloud_image_id = str(measurement_row.get('image_id') or '').strip()
        cloud_obs_id = image_to_obs.get(cloud_image_id)
        if not cloud_obs_id:
            continue
        grouped.setdefault(cloud_obs_id, []).append(dict(measurement_row or {}))
    for rows in grouped.values():
        # Stable: keeps the read order (measured_at, id) within an image.
        rows.sort(key=lambda row: str(row.get('image_id') or ''))
    return grouped
