"""The disclosure rules of an observation (redesign §2 V8).

Which local values narrow or widen what an observation discloses to others
(its audience, Public GPS, spore-data visibility), read against the cloud
values this desktop last acknowledged, and :func:`privacy_hold`, the one
answer to "must a child write of this observation wait for a narrowing to
land first". A leaf below the save scheduler (which sends the narrowing)
and the child writer (which asks before every child write).
"""

from __future__ import annotations

import json
import sqlite3

from database import observation_sync_state as state
from utils.cloud_sync_impl.push_payloads import _observation_push_payload


#: The reason a landed audience narrowing records on the visibility review,
#: beside the edit it carried (``intent:<id>``).
NARROWING_SAVED = 'privacy_narrowing_saved'

_VISIBILITY_RANK = {'private': 0, 'friends': 1, 'public': 2}


def _cloud_visibility(value) -> str | None:
    text = str(value or '').strip().lower()
    return text if text in _VISIBILITY_RANK else None


def _narrowing_target(local: dict, remote: dict) -> tuple[str | None, str | None]:
    """``(target, observed)``: the local audience when it is strictly
    narrower than the cloud audience read, else ``(None, observed)``."""
    target = _cloud_visibility(_observation_push_payload(local, local=True).get('visibility'))
    observed = _cloud_visibility(remote.get('visibility'))
    if target is None or observed is None or _VISIBILITY_RANK[target] >= _VISIBILITY_RANK[observed]:
        return None, observed
    return target, observed


def privacy_hold(cursor, observation_id: int) -> str | None:
    """Why a child write of this observation must wait for a narrower
    disclosure to reach the cloud (owner decision 2026-12-17, V8), read on
    the caller's transaction; ``None`` when nothing holds it: an outstanding
    save, a local audience, Public GPS or spore-data visibility narrower
    than the stored baseline's (a narrowing not yet acknowledged), or,
    without a baseline, an open review. (A resolution writes nothing to the
    cloud, R4: every writer here is automatic.)"""
    observation_id = int(observation_id)
    if state.load_save_attempt(cursor, observation_id) is not None:
        return 'an outstanding save'
    cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
    row = cursor.fetchone()
    if row is None:
        return None
    local = dict(zip([d[0] for d in cursor.description], row))
    cloud_id = str(local.get('cloud_id') or '').strip()
    baseline_obs = None
    if cloud_id:
        try:
            baseline_obs = (json.loads(state.load_baseline(cursor, cloud_id) or '{}') or {}).get('observation')
        except (TypeError, ValueError, AttributeError):
            baseline_obs = None
    if not baseline_obs:
        reviewed = cursor.execute(
            'SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? LIMIT 1', (observation_id,),
        ).fetchone() is not None
        return 'a review of an observation without a baseline' if reviewed else None
    target, _observed = _narrowing_target(local, baseline_obs)
    if target is not None:
        # An automatic write waits for the narrower baseline (the cloud may
        # have been widened again since; R3's hold compares the cloud read).
        return 'an unacknowledged privacy narrowing'
    narrower = _narrower_disclosure_fields(local, baseline_obs, cursor=cursor, observation_id=observation_id)
    return f'an unacknowledged narrowing of {", ".join(narrower)}' if narrower else None


_SPORE_DATA_RANK = {'private': 0, 'friends': 1, 'public': 2}


def _narrower_disclosure_fields(local: dict, baseline_obs: dict, *, cursor=None,
                                observation_id: int | None = None) -> list[str]:
    """Public GPS or spore-data visibility locally strictly narrower than the
    acknowledged cloud value (V8: each is a narrowing as the audience is). A
    baseline that does not record the spore-data visibility reads it as the
    cloud's default (public) when the user recorded an edit of it."""
    mine = _observation_push_payload(local, local=True)
    cloud = _observation_push_payload(baseline_obs, local=False)
    fields = []
    if cloud.get('location_public') is True and mine.get('location_public') is False:
        fields.append('Public GPS')
    known = bool(str(baseline_obs.get('spore_data_visibility') or '').strip())
    if not known and cursor is not None and observation_id is not None:
        known = cursor.execute(
            "SELECT 1 FROM observation_sync_intents WHERE observation_id = ? AND unit = 'spore_data_visibility'",
            (int(observation_id),),
        ).fetchone() is not None
    if known and _SPORE_DATA_RANK.get(mine.get('spore_data_visibility'), 2) < \
            _SPORE_DATA_RANK.get(cloud.get('spore_data_visibility'), 2):
        fields.append('spore-data visibility')
    return fields


# ── Widening (V8: privacy first, widening last) ──────────────────────────────

#: The disclosure fields a save can widen, by the cloud column.
DISCLOSURE_FIELDS = ('visibility', 'location_public', 'spore_data_visibility', 'is_draft')


def widening_fields(local: dict, remote: dict) -> list[str]:
    """The disclosure fields whose local value would disclose strictly more
    to others than the cloud's ``remote`` value: a wider audience, Public
    GPS switched on, a wider spore-data visibility, or a draft published
    (which makes an already public audience effective)."""
    mine = _observation_push_payload(local, local=True)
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
    (``None``: it may go): a disclosure-relevant pending job (the mosaic,
    the spore summaries, a repair), an outstanding child write, a queued
    photo removal, or the stored bytes of an unchecked photo. (Unsent mosaic inputs are the save scheduler's check,
    ``observation_save_push._mosaic_inputs_unsent``, skipped once this sync
    sent the children.) The rest of the save goes; the
    widening waits for a later save (V8)."""
    observation_id = int(observation_id)
    jobs = state.disclosure_jobs_pending(cursor, observation_id)
    if jobs:
        return f'pending {", ".join(jobs)}'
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
