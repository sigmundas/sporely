"""The disclosure rules of an observation (redesign §2 V8).

Which local values narrow or widen what an observation discloses to others
(its audience, Public GPS, spore-data visibility), read against the cloud
row this sync read; :func:`privacy_hold`, the one answer to "must a child
write or a job of this observation wait for a narrowing to land first"; and
:func:`widening_hold`, the one answer to "may a save widen it now". Below
the save scheduler (which sends the narrowing) and the child writer (which
asks before every child write).
"""

from __future__ import annotations

import sqlite3

from database import observation_sync_state as state
from utils.cloud_sync_impl.push_payloads import _observation_push_payload


_VISIBILITY_RANK = {'private': 0, 'friends': 1, 'public': 2}
_SPORE_DATA_RANK = {'private': 0, 'friends': 1, 'public': 2}
_LABELS = {'visibility': 'the audience', 'location_public': 'Public GPS',
           'spore_data_visibility': 'spore-data visibility'}


def _cloud_visibility(value) -> str | None:
    text = str(value or '').strip().lower()
    return text if text in _VISIBILITY_RANK else None


def narrowing_changes(local: dict, remote: dict) -> dict:
    """The disclosure settings locally strictly narrower than the cloud's
    ``remote`` value, with the local value (V8: the audience, Public GPS and
    the spore-data visibility are each a narrowing)."""
    mine = _observation_push_payload(local, local=True)
    cloud = _observation_push_payload(remote, local=False)
    changes: dict = {}
    target, observed = _cloud_visibility(mine.get('visibility')), _cloud_visibility(remote.get('visibility'))
    if target is not None and observed is not None and _VISIBILITY_RANK[target] < _VISIBILITY_RANK[observed]:
        changes['visibility'] = target
    if cloud.get('location_public') is True and mine.get('location_public') is False:
        changes['location_public'] = False
    if _SPORE_DATA_RANK.get(mine.get('spore_data_visibility'), 2) < \
            _SPORE_DATA_RANK.get(cloud.get('spore_data_visibility'), 2):
        changes['spore_data_visibility'] = mine.get('spore_data_visibility')
    return changes


def privacy_hold(cursor, observation_id: int) -> str | None:
    """Why a child write or a job of this observation must wait (owner
    decision 2026-12-17, V8), read on the caller's transaction; ``None`` when
    nothing holds it: an outstanding save, no cloud row read by this sync, or
    a local audience, Public GPS or spore-data visibility narrower than that
    row's. The row as read, never the stored baseline: after a narrowing
    landed, the web can widen the observation again."""
    observation_id = int(observation_id)
    if state.load_save_attempt(cursor, observation_id) is not None:
        return 'an outstanding save'
    cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
    row = cursor.fetchone()
    if row is None:
        return None
    local = dict(zip([d[0] for d in cursor.description], row))
    remote = state.noted_cloud_row(observation_id)
    if remote is None:
        return 'a read of the cloud observation'
    narrower = [_LABELS[name] for name in narrowing_changes(local, remote)]
    return f'a narrowing of {", ".join(narrower)} to reach the cloud' if narrower else None


# ── Widening (V8: privacy first, widening last) ──────────────────────────────

#: The disclosure fields a save can widen, by the cloud column.
DISCLOSURE_FIELDS = ('visibility', 'location_public', 'spore_data_visibility', 'is_draft')


def widening_fields(local: dict, remote: dict, *, local_row: bool = True) -> list[str]:
    """The disclosure fields whose local value would disclose strictly more
    to others than the cloud's ``remote`` value: a wider audience, Public
    GPS switched on, a wider spore-data visibility, or a draft published
    (which makes an already public audience effective). ``local_row=False``:
    ``local`` is in the cloud's representation too (a request's effect)."""
    mine = _observation_push_payload(local, local=local_row)
    cloud = _observation_push_payload(remote, local=False)
    fields = []
    if _VISIBILITY_RANK.get(_cloud_visibility(mine.get('visibility')) or '', -1) > \
            _VISIBILITY_RANK.get(_cloud_visibility(cloud.get('visibility')) or '', 99):
        fields.append('visibility')
    if mine.get('location_public') is True and cloud.get('location_public') is not True:
        fields.append('location_public')
    if _SPORE_DATA_RANK.get(mine.get('spore_data_visibility'), 2) > \
            _SPORE_DATA_RANK.get(cloud.get('spore_data_visibility'), 2):
        fields.append('spore_data_visibility')
    if cloud.get('is_draft') is True and mine.get('is_draft') is False:
        fields.append('is_draft')
    return fields


def widening_hold(cursor, observation_id: int) -> str | None:
    """Why a save that widens this observation's disclosure must wait
    (``None``: it may go): no complete read of its photos and measurements by
    this sync, a job without a verified output for the inputs the
    observation will have after the save (its local rows and disclosure,
    which the job compared with the cloud's), an outstanding child write, a
    queued photo removal, or the stored bytes of an unchecked photo. The rest
    of the save goes; the widening waits for a later save (V8)."""
    from utils.cloud_sync_impl.job_inputs import owed_jobs

    observation_id = int(observation_id)
    if not state.children_read(observation_id):
        return 'its photos and measurements could not be read'
    jobs = owed_jobs(cursor, observation_id)
    if jobs:
        return f'the {" and the ".join(job.replace("_", " ") for job in jobs)} not up to date in the cloud'
    if state.observation_child_ops(cursor, observation_id):
        return 'an outstanding photo or measurement write'
    row = cursor.execute('SELECT cloud_id FROM observations WHERE id = ?', (observation_id,)).fetchone()
    if row is None:
        return None
    try:
        removal = cursor.execute(
            "SELECT 1 FROM image_tombstones WHERE delete_synced_at IS NULL "
            "AND (local_observation_id = ? OR deleted_observation_cloud_id = ?) LIMIT 1",
            (observation_id, str(row[0] or '').strip() or None),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise
        removal = None
    if removal:
        return 'a queued photo removal'
    # (One under a photo removed in the cloud is not disclosed by a widening.)
    if any(not cursor.execute('SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ?',
                              (entry['image_cloud_id'],)).fetchone()
           for entry in state.queued_measurement_deletions(cursor, observation_id)):
        return 'a queued measurement deletion'
    if _unwanted_promotions(cursor, observation_id):
        return 'the bytes of an unchecked photo, not removed yet'
    return None


def _unwanted_promotions(cursor, observation_id: int) -> list[int]:
    """The unchecked photos whose unfinished promotion may still have bytes
    in the cloud (``anchors.release_unwanted_promotion`` removes them)."""
    from utils.cloud_sync_impl.image_policy import cloud_image_bytes_desired
    from utils.cloud_sync_impl.sync_state import _cloud_image_promotion_pending_key

    prefix = _cloud_image_promotion_pending_key(observation_id, '')
    try:
        keys = cursor.execute("SELECT key FROM settings WHERE substr(key, 1, ?) = ? AND value <> ''",
                              (len(prefix), prefix)).fetchall()
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise
        keys = []
    ids = [int(key[len(prefix):]) for (key,) in keys if key[len(prefix):].isdigit()]
    return [image_id for image_id in ids if not cloud_image_bytes_desired(observation_id, image_id)]
