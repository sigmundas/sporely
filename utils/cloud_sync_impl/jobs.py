"""The derived jobs of an observation (redesign §11.4, stage R3; V5, V8).

The public spore mosaic and the structured spore summaries are computed from
an observation's public measurements (``job_inputs``) and run only here,
called by the ordinary push after the observation's child writes. A job is
owed when its last verified output was for other inputs; nothing records it
as owed.

A run reads the observation's inventory again, after the child writes: a
measurement whose cloud row differs from the local one is not decided yet, so
the jobs wait; one the cloud does not hold on a live photo is no input. Each
job then

1. starts in a transaction that checks the inputs, the review locks, the
   outstanding child writes and the privacy hold, and forgets the job's
   recorded output (:func:`_begin`; checked again before each later step
   that changes what is served);
2. writes its output;
3. reads back what is served, and records the digest only when that is
   exactly the output for the inputs, which are still current.

A held or failed job stays owed; ``reasons`` says why, and so does the message
of a widening it holds. The observation's cover keys are the third derived
output (:func:`refresh_cover_keys`); they need no record, because the
inventory holds both the keys and the photos.
"""

from __future__ import annotations

from urllib.parse import quote

from database import observation_sync_state as state
from database.schema import get_connection
from utils.spore_summary_sync import STATUS_SYNCED as SUMMARY_SYNCED
from utils.spore_summary_sync import sync_observation_spore_summaries

from utils.cloud_sync_impl.capabilities import read_child_inventory
from utils.cloud_sync_impl.common import _normalize_cloud_media_key
from utils.cloud_sync_impl.disclosure import privacy_hold
from utils.cloud_sync_impl.errors import (
    ChildInventoryRefusedError,
    is_cloud_auth_error,
    is_cloud_temporary_unavailable_error,
)
from utils.cloud_sync_impl.job_inputs import JobHeld, JobInputs, JobRun, load_job_inputs
from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_NONE, classify_measurement
from utils.cloud_sync_impl.spore_mosaic import MOSAIC_DONE, _push_spore_mosaic_for_observation
from utils.cloud_sync_impl.sync_commit import AUTOMATIC, review_lock


def jobs_held(cursor, observation_id: int, *, retiring: bool = False) -> str | None:
    """Why the jobs of this observation may not run now (``None``: they may):
    a locked input (any review of its photos or measurements, collective or
    per row, of the disclosure they publish under, or of the whole row), an
    outstanding child write, or a narrowing that has not landed (V8).
    ``retiring``: for a run that only deletes an outdated mosaic, a review of
    photos or measurements holds nothing (owner decision 2026-12-23 B)."""
    observation_id = int(observation_id)
    reviews = set(state.review_ids(cursor, observation_id))
    locked = reviews & {'spore_data_visibility', 'visibility', state.WHOLE_ROW_REVIEW}
    if not retiring:
        locked |= {unit for unit in reviews if state.is_child_unit(unit)}
        locked |= review_lock(cursor, observation_id, ['photo:*', 'measurement:*'], AUTOMATIC)
    if locked:
        return f'its inputs are under review ({", ".join(sorted(locked))})'
    if state.observation_child_ops(cursor, observation_id):
        return 'a write of one of its children is outstanding'
    held = privacy_hold(cursor, observation_id)
    return f'it waits for {held}' if held else None


def _begin(inputs: JobInputs, job: str, account: str, *, retiring: bool = False) -> None:
    """The start transaction of a job, and its check before each later change
    of what is served: the inputs are still the ones read, nothing holds
    them, and the output recorded for the job is forgotten (from here what is
    served may be neither the old output nor the new one)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        current = load_job_inputs(cursor, inputs.observation_id)
        reason = ('its inputs changed meanwhile' if not _same_inputs(inputs, current, job)
                  else jobs_held(cursor, inputs.observation_id, retiring=retiring))
        if reason:
            conn.rollback()
            raise JobHeld(reason)
        state.record_job_output(cursor, inputs.observation_id, job, account=account, cloud_id=inputs.cloud_id,
                                link_generation=inputs.link_generation, input_digest='')
        if job == 'mosaic':
            state.store_mosaic_evidence(cursor, inputs.observation_id,
                                        f":{inputs.mosaic_evidence.partition(':')[2]}")
        conn.commit()
    finally:
        conn.close()


def _same_inputs(inputs: JobInputs, current: JobInputs | None, job: str) -> bool:
    return current is not None and (
        (current.cloud_id, current.link_generation, current.digests[job])
        == (inputs.cloud_id, inputs.link_generation, inputs.digests[job]))


def _acknowledge_job(inputs: JobInputs, job: str, account: str, *, served: str = '') -> bool:
    """Record the job's verified output, when its inputs are still current."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        if not _same_inputs(inputs, load_job_inputs(cursor, inputs.observation_id), job):
            conn.rollback()
            return False
        state.record_job_output(cursor, inputs.observation_id, job, account=account, cloud_id=inputs.cloud_id,
                                link_generation=inputs.link_generation, input_digest=inputs.digests[job])
        if job == 'mosaic':
            # What the served atlas shows, for a later run (its tiles go with
            # their measurements, the pixels do not).
            state.store_mosaic_evidence(cursor, inputs.observation_id,
                                        f'{inputs.digests[job]}:{served}' if served else '')
        conn.commit()
        return True
    finally:
        conn.close()


def _public_rows(inputs: JobInputs, inventory: dict, *, retiring: bool = False) -> list[dict]:
    """The input rows the cloud holds on a live photo of the observation.
    Raises :class:`JobHeld` for one whose cloud row differs: an unsent or
    undecided change, which the child reconciler settles first (a run that
    is ``retiring`` publishes no value, so there the row is still an input)."""
    live = {str(row.get('id')) for row in inventory.get('images') or [] if not str(row.get('deleted_at') or '').strip()}
    cloud = {str(row.get('id')): row for row in inventory.get('measurements') or []
             if str(row.get('image_id')) in live}
    rows = []
    for row in inputs.rows:
        remote = cloud.get(str(row['cloud_id']).strip())
        if remote is None:
            continue
        if not retiring and classify_measurement(row, remote, remote, cloud_image_id=str(row['image_cloud_id']).strip()
                                ).action != MEASUREMENT_NONE:
            raise JobHeld(f'measurement {row["id"]} differs from its cloud row (not synced yet)')
        rows.append(row)
    return rows


def _require_own_disclosure(inputs: JobInputs, cloud: dict) -> None:
    """The spores are public here and not in the cloud only by this device's
    own pending edit; otherwise another client narrowed them, and the jobs
    wait until that is applied here."""
    if not inputs.spores_public or str(cloud.get('spore_data_visibility') or 'public') == 'public':
        return
    conn = get_connection()
    try:
        edited = conn.execute("SELECT 1 FROM observation_sync_intents WHERE observation_id = ? AND unit = ?", (
            inputs.observation_id, state.unit_for_column('spore_data_visibility'))).fetchone()
        conn.commit()
    finally:
        conn.close()
    if not edited:
        raise JobHeld('the spore data was made less public elsewhere; applied here first')


def _photo_keys(inventory: dict) -> frozenset[str]:
    from utils.r2_storage import media_variant_key

    keys = set()
    rows = [*(inventory.get('images') or []), {'storage_path': (inventory.get('observation') or {}).get('image_key')}]
    for row in rows:
        for column in ('storage_path', 'original_storage_path'):
            key = _normalize_cloud_media_key(row.get(column))
            if key:
                keys |= {key, _normalize_cloud_media_key(media_variant_key(key, 'thumb'))}
    return frozenset(keys)


def _run_summary(client, run: JobRun, source_app_version) -> str:
    """Write the summaries, then compare what is served with them again: the
    output is verified when a pass finds nothing to write. (A missing table
    proves nothing about older rows: the job stays owed.)"""
    for _pass in range(2):
        result = sync_observation_spore_summaries(
            client, local_observation_id=run.inputs.observation_id, remote_observation_id=run.inputs.cloud_id,
            user_id=client.user_id, source_app_version=source_app_version,
            load_measurements=lambda _observation_id: run.rows, before_write=run.begin,
        )
        if result.get('status') != SUMMARY_SYNCED:
            return str(result.get('status'))
        if not any(int(result.get(key) or 0) for key in ('inserted', 'updated', 'deleted')):
            return ''
    return 'the summaries served are not the ones written'


def run_jobs(client, observation_id: int, *, errors: list, source_app_version=None, status_cb=None) -> dict:
    """Run the jobs one observation owes. Returns ``{'acknowledged': [...],
    'owed': [...], 'reasons': {job: why}}``; auth and outage errors
    propagate."""
    outcome: dict = {'acknowledged': [], 'owed': [], 'reasons': {}}
    conn = get_connection()
    try:
        cursor = conn.cursor()
        inputs = load_job_inputs(cursor, int(observation_id))
        owed = inputs.owed() if inputs is not None else []
        reason = jobs_held(cursor, int(observation_id)) if owed else None
        # Under a review of its photos or measurements the mosaic job only
        # deletes what no longer may be shown.
        retiring = bool(reason) and 'mosaic' in owed and not jobs_held(cursor, int(observation_id), retiring=True)
        conn.commit()
    finally:
        conn.close()
    if not owed:
        return outcome
    rows: list[dict] = []
    photo_keys: frozenset[str] = frozenset()
    if not reason or retiring:
        try:
            inventory = read_child_inventory(client, inputs.cloud_id, inputs.observation_id)
            _require_own_disclosure(inputs, inventory.get('observation') or {})
            rows, photo_keys = _public_rows(inputs, inventory, retiring=retiring), _photo_keys(inventory)
        except (ChildInventoryRefusedError, JobHeld) as exc:
            reason, retiring = str(exc), False
    for job in owed:
        why, failed = reason, False
        if not why or (retiring and job == 'mosaic'):
            run = JobRun(inputs=inputs, rows=rows, photo_keys=photo_keys, status_cb=status_cb, retire_only=retiring,
                         begin=lambda job=job: _begin(inputs, job, str(client.user_id), retiring=retiring))
            try:
                if job == 'mosaic':
                    status = _push_spore_mosaic_for_observation(client, run)
                    why = '' if status in MOSAIC_DONE else reason or status
                else:
                    run.begin()
                    why = _run_summary(client, run, source_app_version)
                failed = bool(why) and not retiring
                if not why and not _acknowledge_job(inputs, job, str(client.user_id), served=run.served):
                    why = 'its inputs changed meanwhile'
            except JobHeld as exc:
                why = str(exc)
            except Exception as exc:
                if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                    raise
                why, failed = str(exc) or type(exc).__name__, True
        if failed:
            errors.append(f'obs {observation_id}: the {job.replace("_", " ")} could not be updated: {why}')
        if why:
            outcome['owed'].append(job)
            outcome['reasons'][job] = why
            print(f'[cloud_sync] obs {observation_id}: {job} job stays owed: {why}', flush=True)
        else:
            outcome['acknowledged'].append(job)
    return outcome


def refresh_cover_keys(client, ctx) -> None:
    """Point the observation's cover keys at its first photo with a file (none
    left: at nothing): when it has none, or they name another of its photos (a reorder, a
    removal or a crash before the last cover write). A cover that names no
    photo of the observation, or only half a pair, is another client's and
    stays. One PATCH, conditional on the keys read. ``ctx``: the media push's
    child pass; its read is taken again when the pass sent a photo or an
    order."""
    from utils.r2_storage import media_variant_key

    observation, photos = ctx.observation, list(ctx.photos.values())
    if ctx.cover_inputs_sent:
        inventory = read_child_inventory(client, ctx.obs_cloud_id, ctx.observation_id)
        observation, photos = inventory.get('observation') or {}, inventory.get('images') or []
    keys = {str(row.get('id')): _normalize_cloud_media_key(row.get('storage_path')) for row in photos}
    if not {'image_key', 'thumb_key'} <= set(observation):
        return
    with_file = [row for row in photos if keys[str(row.get('id'))] and not str(row.get('deleted_at') or '').strip()]
    first = min(with_file, key=lambda row: (int(row.get('sort_order') or 0), int(row.get('id') or 0)), default=None)
    first = keys[str(first['id'])] if first is not None else None
    wanted = {'image_key': first, 'thumb_key': media_variant_key(first, 'thumb') if first else None}
    current = {column: observation.get(column) for column in wanted}
    own_pair = current['image_key'] in keys.values() and current['thumb_key'] == media_variant_key(
        current['image_key'], 'thumb')
    if current == wanted or not (own_pair or not any(current.values())):
        return
    as_read = ''.join(f'&{column}=is.null' if value is None else f'&{column}=eq.{quote(str(value), safe="")}'
                      for column, value in current.items())
    client._patch(f'observations?id=eq.{ctx.obs_cloud_id}&user_id=eq.{client.user_id}{as_read}', wanted,
                  write='observation.cover_keys', returning=True)
