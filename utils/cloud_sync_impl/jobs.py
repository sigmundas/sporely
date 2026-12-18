"""Automatic jobs with persisted pending state (redesign §2 "pending job",
V5, V8; stage S4b).

A job is automatic work derived from an observation's children: the public
spore mosaic and the structured spore summaries. It is **owed** while its
record exists in ``observation_sync_pending_jobs``: the committer records
it in the transaction that makes it owed (an acknowledged measurement write
or create, an imported cloud measurement, the S4 migration, a link, the
first discovery of an observation by a pull, a repair pass that finds the
output stale), and only :func:`run_jobs`, called by the ordinary sync, ends
it, in the commit that acknowledges its output for the inputs it was
computed from. Nothing else infers that the work is done.

A job never runs while any of its inputs is locked (a review of any photo
or measurement of the observation, or of the whole row), while a write of
one of its children is outstanding, or while a narrowing of the
observation's disclosure is not acknowledged (V8): it is skipped and keeps
its record. A disclosure-relevant pending job holds a widening of the
observation (``disclosure.widening_hold``) until it is acknowledged.

The inputs are digested from the local rows the jobs read
(:func:`input_digest`): the digest is recorded on the job before it runs,
and the acknowledgement ends the job only when the digest is still the
current one (an edit made while the job ran leaves it owed).
"""

from __future__ import annotations

import hashlib
import json

from database import observation_sync_state as state
from database.schema import get_connection
from utils.spore_summary_sync import (
    STATUS_SYNCED as SUMMARY_SYNCED,
    sync_observation_spore_summaries,
)

from utils.cloud_sync_impl.disclosure import privacy_hold
from utils.cloud_sync_impl.errors import is_cloud_auth_error, is_cloud_temporary_unavailable_error
from utils.cloud_sync_impl.spore_mosaic import (
    MOSAIC_STATUS_GENERATED,
    MOSAIC_STATUS_SKIP_NO_ELIGIBLE_MEASUREMENTS,
    MOSAIC_STATUS_SKIP_NO_PUBLIC_SPORE_DATA,
    MOSAIC_STATUS_SKIP_UNCHANGED,
    _push_spore_mosaic_for_observation,
)
from utils.cloud_sync_impl.sync_commit import AUTOMATIC, review_lock

#: The jobs the ordinary sync runs, in order.
RUNNABLE_JOBS = ('mosaic', 'spore_summary')
#: Mosaic outcomes that are the output for the current inputs.
_MOSAIC_DONE = frozenset({MOSAIC_STATUS_GENERATED, MOSAIC_STATUS_SKIP_UNCHANGED})
#: Mosaic outcomes of an empty input set: done only once no mosaic of the
#: observation is delivered any more (an older one may show removed inputs).
_MOSAIC_EMPTY = frozenset({MOSAIC_STATUS_SKIP_NO_PUBLIC_SPORE_DATA, MOSAIC_STATUS_SKIP_NO_ELIGIBLE_MEASUREMENTS})

_PHOTO_INPUTS = (
    'id', 'cloud_id', 'image_type', 'filepath', 'scale_microns_per_pixel', 'resample_scale_factor',
    'calibration_id', 'objective_name', 'mount_medium', 'stain', 'sample_type', 'sample_source', 'contrast',
    'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
)
_MEASUREMENT_INPUTS = (
    'id', 'cloud_id', 'image_id', 'length_um', 'width_um', 'measurement_type', 'gallery_rotation',
    'p1_x', 'p1_y', 'p2_x', 'p2_y', 'p3_x', 'p3_y', 'p4_x', 'p4_y', 'measured_at',
)


def _job_rows(cursor, sql: str, params) -> list[dict]:
    cursor.execute(sql, params)
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def input_digest(cursor, observation_id: int) -> str:
    """The digest of everything the jobs of an observation read locally:
    its spore-data visibility, its microscope photos and their
    measurements."""
    observation_id = int(observation_id)
    obs = _job_rows(cursor, 'SELECT spore_data_visibility FROM observations WHERE id = ?', (observation_id,))
    photos = _job_rows(cursor, 'SELECT * FROM images WHERE observation_id = ? ORDER BY id', (observation_id,))
    measurements = _job_rows(
        cursor, 'SELECT m.* FROM spore_measurements m JOIN images i ON i.id = m.image_id '
                'WHERE i.observation_id = ? ORDER BY m.id', (observation_id,),
    )
    document = {
        'spore_data_visibility': (obs[0] if obs else {}).get('spore_data_visibility'),
        'photos': [{k: row.get(k) for k in _PHOTO_INPUTS} for row in photos
                   if str(row.get('image_type') or '').strip().lower() == 'microscope'],
        'measurements': [{k: row.get(k) for k in _MEASUREMENT_INPUTS} for row in measurements],
    }
    text = json.dumps(document, sort_keys=True, separators=(',', ':'), default=str)
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def jobs_held(cursor, observation_id: int) -> str | None:
    """Why the jobs of this observation may not run now (``None``: they may):
    a locked input (any review of its photos or measurements, collective or
    per row, or of the whole row), an outstanding child write, or an
    unacknowledged narrowing (V8)."""
    observation_id = int(observation_id)
    child_units = {f'photo:{row[0]}' for row in cursor.execute(
        "SELECT cloud_id FROM images WHERE observation_id = ? AND TRIM(COALESCE(cloud_id, '')) <> ''",
        (observation_id,)).fetchall()}
    child_units |= {f'measurement:{row[0]}' for row in cursor.execute(
        "SELECT m.cloud_id FROM spore_measurements m JOIN images i ON i.id = m.image_id "
        "WHERE i.observation_id = ? AND TRIM(COALESCE(m.cloud_id, '')) <> ''", (observation_id,)).fetchall()}
    reviews = set(state.review_ids(cursor, observation_id))
    locked = review_lock(cursor, observation_id, sorted(child_units | {'photo:*', 'measurement:*'}),
                         AUTOMATIC)
    locked |= {unit for unit in reviews if state.is_child_unit(unit)}
    # The observation fields a job reads (the spore-data visibility decides
    # what the mosaic and the summaries publish): a review of it holds them.
    locked |= {unit for unit in reviews if unit in {'spore_data_visibility', 'visibility', state.WHOLE_ROW_REVIEW}}
    if locked:
        return f'its inputs are under review ({", ".join(sorted(locked))})'
    if state.observation_child_ops(cursor, observation_id):
        return 'a write of one of its children is outstanding'
    held = privacy_hold(cursor, observation_id)
    if held:
        return f'it waits for {held}'
    return None


def _job_binding(cursor, observation_id: int) -> tuple[str, int] | None:
    row = cursor.execute('SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?',
                         (int(observation_id),)).fetchone()
    if row is None or not str(row[0] or '').strip():
        return None
    return str(row[0]).strip(), int(row[1] or 0)


def _start_job(observation_id: int, job: str) -> tuple[str, str, int] | None:
    """Record the digest the job is computed from (the committer's half of
    "the job runner records the digest it computes from", §2); ``None``
    when the job is not owed to this target any more."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        binding = _job_binding(cursor, observation_id)
        record = state.pending_jobs(cursor, observation_id).get(job)
        if binding is None or record is None or jobs_held(cursor, observation_id):
            # (Each job checks the locks and the privacy hold again when it
            # starts: an earlier job of this run may have taken long.)
            conn.rollback()
            return None
        digest = input_digest(cursor, observation_id)
        cursor.execute(
            'UPDATE observation_sync_pending_jobs SET input_digest = ?, cloud_id = ?, link_generation = ? '
            'WHERE observation_id = ? AND job = ?',
            (digest, binding[0], binding[1], int(observation_id), job),
        )
        conn.commit()
        return digest, binding[0], binding[1]
    finally:
        conn.close()


def _acknowledge_job(observation_id: int, job: str, digest: str, cloud_id: str, link_generation: int) -> bool:
    """End the job when its output was acknowledged for ``digest`` and the
    inputs are still those (read again in this transaction)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        if input_digest(cursor, observation_id) != digest:
            conn.rollback()
            return False
        ended = state.acknowledge_pending_job(cursor, int(observation_id), job, input_digest=digest,
                                              cloud_id=cloud_id, link_generation=int(link_generation))
        conn.commit()
        return ended
    finally:
        conn.close()


def record_jobs_owed(observation_id: int, jobs, *, reason: str) -> None:
    """Record jobs as owed (a repair pass found their output stale, or a
    pull discovered the observation)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        for job in jobs:
            state.record_pending_job(cursor, int(observation_id), job, reason=reason)
        conn.commit()
    finally:
        conn.close()


def _delivered_mosaic_exists(client, cloud_id: str) -> bool:
    rows = client._get(
        f'spore_measurement_mosaics?observation_id=eq.{cloud_id}&user_id=eq.{client.user_id}&select=id&limit=1'
    )
    return bool(rows)


def _run_mosaic(client, observation_id: int, cloud_id: str, status_cb) -> bool:
    status = _push_spore_mosaic_for_observation(client, observation_id, cloud_id, status_cb=status_cb)
    if status in _MOSAIC_DONE:
        return True
    if status in _MOSAIC_EMPTY:
        # No inputs: done only once no older mosaic is delivered (it may
        # show inputs since removed; its retirement is not automated yet).
        return not _delivered_mosaic_exists(client, cloud_id)
    return False


def _run_summary(client, observation_id: int, cloud_id: str, source_app_version, errors: list) -> bool:
    try:
        result = sync_observation_spore_summaries(
            client, local_observation_id=observation_id, remote_observation_id=cloud_id,
            user_id=client.user_id, source_app_version=source_app_version,
        )
    except Exception as exc:
        if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
            raise
        errors.append(f'obs {observation_id}: spore summary sync failed: {exc}')
        return False
    # (A missing table proves nothing about older rows: the job stays owed.)
    return result.get('status') == SUMMARY_SYNCED


def run_jobs(client, observation_id: int, *, errors: list, source_app_version=None, status_cb=None,
             only=None) -> dict:
    """Run the pending jobs of one observation (the ordinary sync only;
    ``only``: just these kinds, for a repair pass that owes one). Returns
    ``{'acknowledged': [...], 'pending': [...], 'held': reason}``."""
    observation_id = int(observation_id)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        pending = state.pending_jobs(cursor, observation_id)
        held = jobs_held(cursor, observation_id) if pending else None
        conn.commit()
    finally:
        conn.close()
    outcome = {'acknowledged': [], 'pending': sorted(pending), 'held': held}
    if not pending or held:
        if held:
            print(f'[cloud_sync] obs {observation_id}: jobs {sorted(pending)} held: {held}', flush=True)
        return outcome
    for job in RUNNABLE_JOBS:
        if job not in pending or (only is not None and job not in only):
            continue
        started = _start_job(observation_id, job)
        if started is None:
            continue
        digest, cloud_id, generation = started
        try:
            if job == 'mosaic':
                done = _run_mosaic(client, observation_id, cloud_id, status_cb)
            else:
                done = _run_summary(client, observation_id, cloud_id, source_app_version, errors)
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            errors.append(f'obs {observation_id}: {job} job failed: {exc}')
            done = False
        if done and _acknowledge_job(observation_id, job, digest, cloud_id, generation):
            outcome['acknowledged'].append(job)
    conn = get_connection()
    try:
        outcome['pending'] = sorted(state.pending_jobs(conn.cursor(), observation_id))
        conn.commit()
    finally:
        conn.close()
    return outcome
