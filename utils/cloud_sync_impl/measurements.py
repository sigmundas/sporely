"""Measurement push: the remote measurement identity cache, per-observation
measurement push and the remote measurement verification schedule.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S6 of the cloud-sync extraction, except that ``_push_measurements_for_observation``
sets ``sqlite3.Row`` instead of ``__import__('sqlite3').Row`` (the same object):
owners may not use dynamic import machinery.
"""

from __future__ import annotations

import sqlite3

from database.observation_sync_state import child_write_allowed_for_image
from database.schema import get_app_settings, get_connection

from utils.cloud_sync_impl.anchors import (
    _ensure_metadata_anchors_for_public_spore_observation,
)
from utils.cloud_sync_impl.baseline import kept_only_on_this_device
from utils.cloud_sync_impl.common import (
    _join_select_columns,
    _safe_int,
)
from utils.cloud_sync_impl.child_identity import clear_legacy_marker
from utils.cloud_sync_impl.errors import (
    ChildAdoptionConflictError,
    CloudSyncError,
    CloudUploadRefusedError,
    _is_reviewable_child_adoption_conflict,
    is_cloud_auth_error,
    is_cloud_temporary_unavailable_error,
)
from utils.cloud_sync_impl.progress import _cloud_sync_perf_counter
from utils.cloud_sync_impl.sync_writer import ChildOpHeld
from utils.cloud_sync_impl.tombstones import _local_tombstoned_cloud_image_ids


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


def _build_remote_measurement_identity_cache(remote_measurements: list[dict] | None) -> dict[str, dict]:
    cache: dict[str, dict] = {}
    for row in remote_measurements or []:
        remote_row = dict(row or {})
        cloud_id = str(remote_row.get('id') or '').strip()
        if cloud_id:
            cache[f'cloud:{cloud_id}'] = remote_row
    return cache


def _measurement_push_lookup_keys(measurement_row: dict | None) -> list[str]:
    """Cache keys a push may target: the verified ``cloud_id`` only."""
    row = dict(measurement_row or {})
    cloud_id = str(row.get('cloud_id') or '').strip()
    return [f'cloud:{cloud_id}'] if cloud_id else []


def fetch_remote_measurement_identity_cache(
    client,
    image_cloud_ids: list[str],
) -> dict[str, dict]:
    fetcher = getattr(client, 'pull_measurements_for_images', None)
    if not callable(fetcher):
        return {}
    remote_measurements = fetcher(image_cloud_ids)
    return _build_remote_measurement_identity_cache(remote_measurements)


def _push_measurements_for_observation(
    client: SporelyCloudClient,
    obs_local_id: int,
    measurement_ids: set[int] | None = None,
) -> None:
    """Push all spore measurements for an observation's microscope images to the cloud.

    Only measurements whose image has a committed cloud_id are included: a
    child waits for its parent. Each row goes through the state machine of
    ``SporelyCloudClient.push_measurement`` (PATCH by verified cloud_id, or
    create with its sync_key). A linked row whose cloud copy is gone is never
    re-created. Per-row failures leave those rows untouched and are raised
    together after the loop, so the caller keeps the observation dirty.
    """
    # (The review rule is per row, S4b: each write is authorized by the
    # writer under its row's review lock and the collective child units.)
    push_start = _cloud_sync_perf_counter()
    # Keyed rows whose cloud copy differs (anchors, measurements): owner
    # decisions, raised typed after the other rows are pushed so the caller
    # routes the observation to conflict review.
    adoption_conflicts: list[ChildAdoptionConflictError] = []
    anchor_conflict_messages: list[str] = []
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        observation_row = conn.execute(
            'SELECT * FROM observations WHERE id = ?',
            (int(obs_local_id),),
        ).fetchone()
    finally:
        conn.close()
    if observation_row is not None:
        observation = dict(observation_row)
        anchor_result = _ensure_metadata_anchors_for_public_spore_observation(
            client,
            observation,
            int(obs_local_id),
            str(observation.get('cloud_id') or '').strip(),
        ) or {}
        for conflict in anchor_result.get('adoption_conflicts') or []:
            if _is_reviewable_child_adoption_conflict(conflict):
                adoption_conflicts.append(conflict)
                anchor_conflict_messages.append(f'anchor: {conflict}')

    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT m.*,
                   i.cloud_id AS image_cloud_id
            FROM spore_measurements m
            JOIN images i ON i.id = m.image_id
            WHERE i.observation_id = ?
              AND i.image_type = 'microscope'
              AND i.cloud_id IS NOT NULL
            ORDER BY m.id
            ''',
            (obs_local_id,),
        )
        measurements = [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()

    # "Keep only on this device": an unlinked measurement the user kept here
    # is never created in the cloud.
    kept_here = kept_only_on_this_device(
        str(dict(observation_row).get('cloud_id') or '') if observation_row is not None else '')[1]
    measurements = [row for row in measurements
                    if _safe_int(row.get('id')) not in kept_here or str(row.get('cloud_id') or '').strip()]
    if measurement_ids is not None:
        selected_ids = {_safe_int(value) for value in measurement_ids if _safe_int(value) > 0}
        measurements = [
            row for row in measurements if _safe_int(row.get('id')) in selected_ids
        ]

    tombstoned_cloud_ids = _local_tombstoned_cloud_image_ids(
        [
            str(row.get('image_cloud_id') or '').strip()
            for row in measurements
            if str(row.get('image_cloud_id') or '').strip()
        ]
    )
    if tombstoned_cloud_ids:
        filtered_measurements: list[dict] = []
        for meas in measurements:
            cloud_image_id = str(meas.get('image_cloud_id') or '').strip()
            if cloud_image_id and cloud_image_id in tombstoned_cloud_ids:
                print(
                    f'[cloud_sync] Warning: obs {int(obs_local_id)}: skipped cloud measurement '
                    f'{meas["id"]} because cloud image {cloud_image_id} has a local tombstone'
                )
                continue
            filtered_measurements.append(meas)
        measurements = filtered_measurements

    remote_measurement_cache = fetch_remote_measurement_identity_cache(
        client,
        sorted(
            {
                str(row.get('image_cloud_id') or '').strip()
                for row in measurements
                if str(row.get('image_cloud_id') or '').strip()
            }
        ),
    )

    pushed_cloud_ids: set[str] = set()
    held_rows: list[ChildOpHeld] = []
    local_id_stamp_failures: list[int] = []
    push_failures: list[str] = list(anchor_conflict_messages)
    for meas in measurements:
        cloud_image_id = str(meas.get('image_cloud_id') or '').strip()
        if not cloud_image_id:
            continue
        try:
            cloud_meas_id = client.push_measurement(
                meas,
                cloud_image_id,
                remote_measurement_cache=remote_measurement_cache,
            )
        except ChildOpHeld as e:
            # Reviewed or held on its own row (its review is recorded): the
            # other measurements go on; the observation stays pending.
            print(f'[cloud_sync] Measurement {meas["id"]} held ({e.reason}): {e}')
            held_rows.append(e)
            continue
        except Exception as e:
            if (
                is_cloud_auth_error(e)
                or is_cloud_temporary_unavailable_error(e)
                or isinstance(e, CloudUploadRefusedError)
            ):
                raise
            print(f'[cloud_sync] Measurement {meas["id"]} push failed: {e}')
            push_failures.append(f'measurement {meas["id"]}: {e}')
            if _is_reviewable_child_adoption_conflict(e):
                adoption_conflicts.append(e)
            continue

        pushed_cloud_ids.add(cloud_meas_id)

        # Split the local cloud_id stamp into its own try/except so a
        # local UPDATE failure becomes VISIBLE instead of getting
        # swallowed by the broad "push failed" handler above. Without
        # this, a database lock / stale connection could silently
        # prevent cloud_id from ever being persisted locally, which is
        # exactly the "reconcile keeps pushing the same measurements"
        # failure mode.
        normalized_cloud_meas_id = str(cloud_meas_id or '').strip()
        normalized_local_cloud_id = str(meas.get('cloud_id') or '').strip()
        if normalized_cloud_meas_id and normalized_local_cloud_id != normalized_cloud_meas_id:
            try:
                conn = get_connection()
                try:
                    conn.execute('BEGIN IMMEDIATE')
                    if not child_write_allowed_for_image(conn.cursor(), meas.get('image_id')):
                        # The observation moved since this push read it (B2).
                        conn.rollback()
                        raise CloudSyncError('observation changed during the measurement push')
                    conn.execute(
                        'UPDATE spore_measurements SET cloud_id = ? WHERE id = ?',
                        (normalized_cloud_meas_id, int(meas['id'])),
                    )
                    clear_legacy_marker(conn, 'spore_measurements', int(meas['id']))
                    conn.commit()
                finally:
                    conn.close()
            except Exception as stamp_exc:
                local_id_stamp_failures.append(int(meas.get('id') or 0))
                print(
                    f'[cloud_sync] Measurement {meas["id"]} cloud_id stamp '
                    f'failed (cloud id={cloud_meas_id!r}): {stamp_exc}',
                    flush=True,
                )

    push_elapsed = _cloud_sync_perf_counter() - push_start
    stamp_failure_suffix = (
        f' local_stamp_failures={len(local_id_stamp_failures)}'
        if local_id_stamp_failures else ''
    )
    print(
        (
            f'[cloud_sync] Observation {obs_local_id}: measurement push finalized '
            f'measurements={len(measurements)} pushed={len(pushed_cloud_ids)}'
            f'{stamp_failure_suffix} '
            f'duration={push_elapsed * 1000:.0f}ms'
        ),
        flush=True,
    )
    if held_rows and not push_failures:
        # Every other row went out; the held ones keep the observation
        # pending (the first names them all).
        first = held_rows[0]
        raise ChildOpHeld('; '.join(str(e) for e in held_rows), reason=first.reason,
                          units=[unit for e in held_rows for unit in e.units])
    if push_failures:
        message = (
            f'obs {int(obs_local_id)}: {len(push_failures)} measurement(s) not synced: '
            + '; '.join(push_failures)
        )
        if adoption_conflicts:
            # Same aggregate text, but typed: the caller routes the
            # observation to conflict review instead of a plain error.
            raise ChildAdoptionConflictError(
                message,
                table=adoption_conflicts[0].table,
                cloud_id=adoption_conflicts[0].cloud_id,
                reason='content',
            )
        raise CloudSyncError(message)
