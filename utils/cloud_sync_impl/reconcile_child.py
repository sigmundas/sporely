"""Per-row child reconciliation (desktop sync executor redesign §3.3, S4).

One linked photo at a time, acting on its one decision
(``photo_decision.classify_photo``: none, send, apply or review):

* ``send``   — one version-conditional PATCH of the changed fields, under a
  persisted operation record (``child_writer.authorize_child``),
  acknowledged by the committer; the row's new baseline is its old one with
  only the sent fields taken from the returned row;
* ``apply``  — the cloud's values are committed into the local row with
  the baseline, no cloud write (``reconcile_cloud_photos``, before a
  post-push baseline is stored, from the same read);
* ``review`` — one review of that row (``photo:<cloud id>``), nothing sent
  or applied.

A lost answer is settled from the operation record and a new read, never
from the local diff (§6 "Lost answer with B"): the sent values with
nothing else changed mean it landed; a version that a landed write would
have moved, unchanged over the old values, means it did not land, and it is
delivered again with the same fields and precondition; under option A'
(no child version) old values are uncertain, held and reported, never
resent; anything else (a revert included) is a review.
"""

from __future__ import annotations

import contextvars
from urllib.parse import quote

from database import observation_sync_state as state
from database.schema import get_connection

import utils.cloud_sync_impl.reconciliation.compare as compare
import utils.cloud_sync_impl.child_writer as child_writer
from utils.cloud_sync_impl.baseline import (
    _load_cloud_observation_snapshot,
    _parse_cloud_observation_snapshot,
    image_snapshot_element,
    measurement_snapshot_element,
)
from utils.cloud_sync_impl.calibrations import _local_calibration_id_for_image
from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.errors import CloudUploadRefusedError, CloudWriteRejectedError
from utils.cloud_sync_impl.exif import _record_pull_injected_captured_at
from utils.cloud_sync_impl.image_payloads import _remote_image_payload
from utils.cloud_sync_impl.photo_decision import (  # noqa: F401  (the decision this module acts on)
    APPLY,
    REVIEW,
    SEND,
    _ORDER,
    classify_photo,
)
from utils.cloud_sync_impl.reconciliation.values import _cloud_image_captured_at_to_local
from utils.cloud_sync_impl.sync_commit import (
    AUTOMATIC,
    RESOLUTION,
    abandon_child_op,
    acknowledge_child_op,
    commit_child_apply,
    hold_child_op_uncertain,
    in_resolution_scope,
    record_child_review,
)
from utils.cloud_sync_impl.sync_writer import ChildOp, ChildOpHeld, WriteNoAnswerError


def _baseline_children(obs_cloud_id: str, part: str) -> dict[str, dict]:
    snapshot = _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(str(obs_cloud_id or '')))
    return {
        str(row.get('id') or '').strip(): dict(row)
        for row in (snapshot.get(part) or [])
        if isinstance(row, dict) and str(row.get('id') or '').strip()
    }


def baseline_photos(obs_cloud_id: str) -> dict[str, dict]:
    """The acknowledged photo baselines of the observation linked to
    ``obs_cloud_id``, by photo cloud id."""
    return _baseline_children(obs_cloud_id, 'images')


def baseline_measurements(obs_cloud_id: str) -> dict[str, dict]:
    """The acknowledged measurement baselines of the observation linked to
    ``obs_cloud_id``, by measurement cloud id."""
    return _baseline_children(obs_cloud_id, 'measurements')


def baseline_of_kind(kind: str):
    """The baseline projection of a child row of ``kind``."""
    return photo_baseline_of if kind == 'photo' else measurement_baseline_of


def baselines_of_kind(kind: str, obs_cloud_id: str) -> dict[str, dict]:
    return baseline_photos(obs_cloud_id) if kind == 'photo' else baseline_measurements(obs_cloud_id)


# The local photos a running user's resolution decides (S4 bridge until S5's
# token): only their post-push apply runs with the resolution's authority.
_RESOLUTION_PHOTOS: contextvars.ContextVar[frozenset] = contextvars.ContextVar(
    'resolution_photos', default=frozenset(),
)


class resolution_photos:
    """Run a resolution that decides these local photos."""

    def __init__(self, image_ids):
        self._ids = frozenset(int(i) for i in image_ids or () if int(i or 0) > 0)

    def __enter__(self):
        self._token = _RESOLUTION_PHOTOS.set(self._ids)
        return self

    def __exit__(self, *exc):
        _RESOLUTION_PHOTOS.reset(self._token)
        return False


# ── The cloud write of one row ───────────────────────────────────────────────

def _precondition(remote_row: dict) -> tuple[str, int | None]:
    """The PATCH precondition that pins the row read: its ``row_version``
    (D6 version half, option B), else its ``updated_at`` (option A'). A row
    read without either is never written (``ChildOpHeld``)."""
    version = remote_row.get('row_version')
    if version is not None and not isinstance(version, bool):
        try:
            return f'row_version=eq.{int(version)}', int(version)
        except (TypeError, ValueError):
            pass
    updated_at = str(remote_row.get('updated_at') or '').strip()
    if updated_at:
        return f'updated_at=eq.{quote(updated_at, safe="")}', None
    return '', None


def _returned_row(rows, remote_row: dict, body: dict) -> dict | None:
    if isinstance(rows, list):
        return dict(rows[0] or {}) if rows else None
    # A transport that returns no representation (test doubles): the row as
    # read with the sent values.
    return {**dict(remote_row or {}), **dict(body or {})}


#: Columns whose change is not content but still matters to a decision: the
#: parent and the live state of the row (a move, a tombstone).
_STRUCTURE = ('observation_id', 'image_id', 'deleted_at')


def _same_text(left, right) -> bool:
    return str(left if left is not None else '') == str(right if right is not None else '')


def _content_unchanged(kind: str, before: dict, current: dict) -> bool:
    """No content field, parent or live state moved between two reads."""
    fields = compare.PHOTO_FIELDS if kind == 'photo' else compare.MEASUREMENT_FIELDS
    return all(compare.same(kind, key, before.get(key), current.get(key)) for key in fields if key in before) \
        and all(_same_text(before.get(key), current.get(key)) for key in _STRUCTURE if key in before)


def _sent_unchanged(kind: str, sent: dict, before: dict, current: dict) -> bool:
    """Every column the operation sends still holds its pre-write value
    (another writer did not change what this one intends to replace)."""
    fields = compare.PHOTO_FIELDS if kind == 'photo' else compare.MEASUREMENT_FIELDS
    return all(
        (compare.same(kind, key, before.get(key), current.get(key)) if key in fields
         else _same_text(before.get(key), current.get(key)))
        for key in (sent or {})
    )


def _sent_landed(kind: str, sent: dict, before: dict, current: dict) -> bool:
    """The row holds the sent values and nothing else (content, parent,
    live state) changed against the row as read before the write."""
    fields = compare.PHOTO_FIELDS if kind == 'photo' else compare.MEASUREMENT_FIELDS
    for key, value in (sent or {}).items():
        if key in fields:
            if not compare.same(kind, key, value, current.get(key)):
                return False
        elif key in current and not _same_text(value, current.get(key)):
            return False            # (a column the read did not return proves nothing)
    rest = {key: value for key, value in before.items() if key not in (sent or {})}
    return _content_unchanged(kind, rest, current)


def _versioned(op: ChildOp) -> bool:
    """Whether this write, had it landed, moved the row's version: it is
    pinned by a version (option B) and sent a versioned (content) field."""
    fields = compare.PHOTO_FIELDS if op.kind == 'photo' else compare.MEASUREMENT_FIELDS
    return op.expected_row_version is not None and any(key in fields for key in op.sent)


def _pin_unmoved(op: ChildOp, current: dict) -> bool:
    """Whether the row's version shows that no delivery of ``op`` landed: a
    versioned write would have moved it. Under option A' nothing proves it
    (``updated_at`` alone is not taken as proof), so old values are
    uncertain there."""
    return _versioned(op) and current.get('row_version') == op.expected_row_version


def _table(kind: str) -> str:
    return 'observation_images' if kind == 'photo' else 'spore_measurements'


def _row_path(client, op: ChildOp, cloud_id: str) -> str:
    """The row the operation writes, filtered by owner, its precondition,
    and for a photo the parent and live state it was decided on (a move or a
    tombstone since the read matches nothing)."""
    path = f'{_table(op.kind)}?id=eq.{cloud_id}&user_id=eq.{client.user_id}'
    if op.precondition:
        path += f'&{op.precondition}'
    if op.kind == 'measurement':
        parent = str((op.before or {}).get('image_id') or '').strip()
        if parent:
            path += f'&image_id=eq.{parent}'        # never written after a move
        for key in ('image_key', 'thumb_key'):
            if key in (op.sent or {}) and key in (op.before or {}):
                # Unversioned: replaces only the key it read (its exact value).
                old_key = (op.before or {}).get(key)
                path += f'&{key}=is.null' if old_key is None else f'&{key}=eq.{quote(str(old_key), safe="")}'
    if op.kind == 'photo':
        parent = str((op.before or {}).get('observation_id') or '').strip()
        if parent:
            path += f'&observation_id=eq.{parent}'
        if 'deleted_at' not in (op.sent or {}):
            path += '&deleted_at=is.null'     # (a restore is pinned by its version alone)
        if set(op.sent or {}) & _PHOTO_ATTACH_FIELDS and 'storage_path' in (op.before or {}):
            # A storage key is unversioned: an attachment, and every upload
            # fact of an object (its size, dimensions, EXIF flag), writes
            # only onto the key it read (a newer key written meanwhile
            # matches nothing).
            old_key = str((op.before or {}).get('storage_path') or '').strip()
            path += f'&storage_path=eq.{quote(old_key, safe="")}' if old_key else '&storage_path=is.null'
    return path


def _read_row(client, kind: str, cloud_id: str) -> dict | None:
    rows = client._get(f'{_table(kind)}?id=eq.{cloud_id}&user_id=eq.{client.user_id}&select=*&limit=1')
    return dict(rows[0] or {}) if rows else None


def send_child_patch(client, *, observation_id: int, obs_cloud_id: str, link_generation: int, kind: str,
                     cloud_id: str, local_id: int | None, body: dict, remote_row: dict, authority: str,
                     baseline_of, previous_baseline: dict | None, op_name: str = 'patch',
                     pending_jobs=()) -> dict:
    """Authorize, send once and acknowledge one version-conditional PATCH
    of one child row; returns the acknowledged row.

    ``baseline_of(row)`` is the baseline projection of a row; the row's new
    baseline is ``previous_baseline`` (or, without one, the row as read)
    with only the sent fields taken from the acknowledged row (V6: a
    baseline is what an acknowledged write sent, never a cloud value nobody
    applied locally). A zero-row answer is read again before anything is
    decided; a definite refusal abandons the operation; no answer leaves it
    outstanding for the next sync to settle."""
    unit = state.photo_unit(cloud_id) if kind == 'photo' else state.measurement_unit(cloud_id)
    precondition, expected = _precondition(remote_row)
    if not precondition:
        # A read that pins nothing: a write after it could overwrite an edit
        # made since. The next read decides.
        raise ChildOpHeld(f'{unit}: the row was read without a version or timestamp; not written',
                          reason='precondition', units=[unit])
    before = {key: remote_row.get(key) for key in remote_row}
    op = child_writer.authorize_child(
        observation_id=observation_id, cloud_observation_id=obs_cloud_id, link_generation=link_generation,
        kind=kind, unit_key=unit, op=op_name, authority=authority, expected_row_version=expected,
        sent=dict(body), before=before, precondition=precondition, local_id=local_id,
    )
    return _deliver(client, op, cloud_id=cloud_id, local_id=local_id, remote_row=remote_row,
                    baseline_of=baseline_of, previous_baseline=previous_baseline, pending_jobs=pending_jobs)


def _acknowledged_baseline(kind: str, previous: dict | None, before: dict, projection: dict, sent: dict,
                           baseline_of) -> tuple[dict, bool]:
    """The baseline after an acknowledged write: ``previous`` (without one,
    the row as read before the write, whose content the decision found equal
    to this desktop's) with the sent fields and the non-content columns
    taken from the acknowledged row's ``projection``; ``True`` when that
    equals the whole acknowledged row."""
    content = set(compare.PHOTO_FIELDS if kind == 'photo' else compare.MEASUREMENT_FIELDS)
    merged = dict(previous) if previous is not None else dict(baseline_of(before))
    for key, value in projection.items():
        if key not in content or key in (sent or {}):
            merged[key] = value
    full = all(compare.same(kind, key, merged.get(key), projection.get(key)) for key in content if key in projection)
    return merged, full


def _acknowledge(op: ChildOp, row: dict, *, cloud_id: str, local_id: int | None, baseline_of,
                 previous_baseline: dict | None, pending_jobs=()) -> None:
    if not pending_jobs and (op.kind == 'measurement' or str(
            (op.before or {}).get('image_type') or '').strip().lower() == 'microscope'):
        # A measurement or a microscope photo is an input of the mosaic and
        # the summaries, on every acknowledgement path (a settled lost
        # answer included).
        pending_jobs = MEASUREMENT_JOBS
    version = row.get('row_version')
    baseline, full = _acknowledged_baseline(op.kind, previous_baseline, op.before, baseline_of(row), op.sent,
                                            baseline_of)
    acknowledge_child_op(
        op, baseline=baseline, row_version=version if isinstance(version, int) and full else None,
        cloud_id=cloud_id, local_id=local_id, pending_jobs=pending_jobs,
    )


def _review_and_hold(op: ChildOp, reason: str, message: str):
    """End the operation and review the row, in one commit, whatever the
    authority (a resolution's write the cloud reverted is decided again)."""
    abandon_child_op(op, review_reasons=[reason])
    raise ChildOpHeld(f'{op.unit_key}: {message}', reason='review', units=[op.unit_key])


def _send(client, op: ChildOp, cloud_id: str):
    try:
        return client._patch(_row_path(client, op, cloud_id), dict(op.sent), op=op, returning=True)
    except WriteNoAnswerError:
        raise                       # outstanding: the next sync settles it from the record
    except (CloudWriteRejectedError, CloudUploadRefusedError):
        # A definite refusal: nothing landed; the next sync classifies the
        # values as they are then.
        abandon_child_op(op)
        raise


def _deliver(client, op: ChildOp, *, cloud_id: str, local_id: int | None, remote_row: dict, baseline_of,
             previous_baseline: dict | None = None, pending_jobs=()) -> dict:
    returned = _returned_row(_send(client, op, cloud_id), remote_row, op.sent)
    if returned is not None:
        _acknowledge(op, returned, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                     previous_baseline=previous_baseline, pending_jobs=pending_jobs)
        return returned
    # Zero rows: the row moved since the read (its version, timestamp,
    # parent or live state). The record stays until the new read decides (a
    # crash in between leaves it for the next sync).
    current = _read_row(client, op.kind, cloud_id)
    if current is None:
        abandon_child_op(op)
        raise ChildOpHeld(f'{op.unit_key}: the cloud row is gone; not written', reason='stale',
                          units=[op.unit_key])
    if _sent_landed(op.kind, op.sent, op.before, current):
        # The row holds what this write sends and nothing else moved (an
        # earlier delivery landed, or the row already held it).
        _acknowledge(op, current, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                     previous_baseline=previous_baseline, pending_jobs=pending_jobs)
        return current
    if op.delivery == 1 and _content_unchanged(op.kind, op.before, current) \
            and _sent_unchanged(op.kind, op.sent, op.before, current) \
            and (op.expected_row_version is None or current.get('row_version') == op.expected_row_version):
        # First delivery, and only an unversioned column this operation does
        # not write moved (``updated_at`` or a media key the Worker wrote):
        # no delivery of it can have landed. Authorized again against the
        # new read, once; its zero rows are read again before a review.
        precondition, expected = _precondition(current)
        abandon_child_op(op)
        if precondition:
            retry = child_writer.authorize_child(
                observation_id=op.observation_id, cloud_observation_id=_obs_cloud_id(op.observation_id),
                link_generation=op.link_generation, kind=op.kind, unit_key=op.unit_key, op=op.op,
                authority=op.authority, expected_row_version=expected, sent=op.sent,
                before={key: current.get(key) for key in current}, precondition=precondition,
                local_id=local_id,
            )
            returned = _returned_row(_send(client, retry, cloud_id), current, retry.sent)
            if returned is not None:
                _acknowledge(retry, returned, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                             previous_baseline=previous_baseline, pending_jobs=pending_jobs)
                return returned
            current = _read_row(client, retry.kind, cloud_id) or {}
            op = retry
            if _sent_landed(op.kind, op.sent, op.before, current):
                _acknowledge(op, current, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                             previous_baseline=previous_baseline, pending_jobs=pending_jobs)
                return current
    # Both sides changed the row: the user decides.
    _review_and_hold(op, 'changed_during_write', 'changed in the cloud since it was read; not written')


def settle_outstanding(client, kind: str, unit_key: str, *, local_id: int | None, baseline_of,
                       previous_baseline: dict | None = None) -> dict | None:
    """Settle the row's outstanding operation, if any, from its record and a
    new read (§6), never from the local diff. Returns the row as it is
    afterwards (``None`` when it has none in the cloud).

    The sent values with nothing else changed: acknowledged (an uncertain
    operation too, once a read shows it landed). The old values under a
    version a landed write would have moved: not landed, delivered again
    with the same fields and precondition; if that delivery cannot be
    authorized now (a review, the privacy hold, a moved photo), the proven
    undelivered operation is abandoned and the row is decided afresh. The
    old values otherwise (option A', a write of unversioned columns): may be
    a revert, uncertain, held and reported, never resent
    (:class:`ChildOpHeld`). Anything else (with a version: a revert
    included): reviewed."""
    conn = get_connection()
    try:
        record = state.load_child_op(conn.cursor(), kind, unit_key)
        conn.commit()
    finally:
        conn.close()
    if record is None:
        return None
    op = ChildOp.from_record(record)
    local_id = op.local_id if op.local_id is not None else local_id
    cloud_id = unit_key.split(':', 1)[1]
    current = _read_row(client, kind, cloud_id)
    if current is None:
        abandon_child_op(op)
        return None
    if _sent_landed(kind, op.sent, op.before, current):
        _acknowledge(op, current, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                     previous_baseline=previous_baseline)
        return current
    if record.get('state') == 'uncertain':
        raise ChildOpHeld(f'{unit_key}: the outcome of an earlier write is uncertain; held',
                          reason='uncertain', units=[unit_key])
    if _pin_unmoved(op, current) and _content_unchanged(kind, op.before, current):
        # The version a landed write would have moved did not move: not landed.
        try:
            resent = child_writer.authorize_child(
                observation_id=op.observation_id, cloud_observation_id=_obs_cloud_id(op.observation_id),
                link_generation=op.link_generation, kind=kind, unit_key=unit_key, op=op.op,
                authority=op.authority, expected_row_version=op.expected_row_version, sent=op.sent,
                before=op.before, precondition=op.precondition, resend=op, local_id=local_id,
            )
        except ChildOpHeld:
            # Proven undelivered and not deliverable now: nothing to settle.
            abandon_child_op(op)
            raise
        return _deliver(client, resent, cloud_id=cloud_id, local_id=local_id, remote_row=current,
                        baseline_of=baseline_of, previous_baseline=previous_baseline)
    if not _versioned(op) and _content_unchanged(kind, op.before, current):
        # Option A' (or a write of unversioned columns): the old values may
        # mean never landed, or landed and reverted. Uncertain. (With a
        # version, a moved version over the old values is a revert: review.)
        hold_child_op_uncertain(op)
        raise ChildOpHeld(f'{unit_key}: the outcome of an earlier write is uncertain; held',
                          reason='uncertain', units=[unit_key])
    # Changed by someone else (a revert included): the user decides.
    _review_and_hold(op, 'changed_after_lost_answer', 'changed in the cloud after an unanswered write; review')


def settle_child_ops(client, observation_id: int, obs_cloud_id: str) -> list[str]:
    """Settle every outstanding child operation of an observation before
    anything else of it is sent (the record decides, §6). Returns the
    messages of rows left held (uncertain, or reviewed by the evidence)."""
    conn = get_connection()
    try:
        records = state.observation_child_ops(conn.cursor(), int(observation_id))
        conn.commit()
    finally:
        conn.close()
    held: list[str] = []
    for record in records:
        if record is None:
            continue
        if record['op'] == 'create':
            message = settle_create(client, record)
            if message:
                held.append(f'obs {observation_id}: {message}')
            continue
        cloud_id = str(record['unit_key']).split(':', 1)[1]
        previous = baselines_of_kind(record['kind'], obs_cloud_id).get(cloud_id)
        try:
            settle_outstanding(client, record['kind'], record['unit_key'], local_id=None,
                               baseline_of=baseline_of_kind(record['kind']), previous_baseline=previous)
        except ChildOpHeld as exc:
            held.append(f'obs {observation_id}: {exc}')
    return held


def settle_create(client, record: dict) -> str | None:
    """Settle an outstanding child create from its record and its key
    (redesign §2 "uncertain outcome"): never sent (``authorized``): it
    ends; a row carrying its ``sync_key``: it ends, and the next push links
    that row by its key (``create_child_row``: the unique key adopts it,
    judged against the local row); no such row: uncertain, held and
    reported (returns the message), never sent again automatically."""
    from utils.cloud_sync_impl.child_identity import read_child_rows

    op = ChildOp.from_record(record)
    if record.get('state') == 'authorized':
        abandon_child_op(op)
        return None
    table = 'observation_images' if op.kind == 'photo' else 'spore_measurements'
    if read_child_rows(client, table, f'sync_key=eq.{op.sync_key}', limit=2):
        abandon_child_op(op)
        return None
    if record.get('state') != 'uncertain':
        hold_child_op_uncertain(op)
    return (f'{op.unit_key}: its create got no answer and no cloud row carries its sync key; '
            f'uncertain, held (Upload again sends it once more)')


def _obs_cloud_id(observation_id: int) -> str:
    conn = get_connection()
    try:
        row = conn.execute('SELECT cloud_id FROM observations WHERE id = ?', (int(observation_id),)).fetchone()
        conn.commit()
    finally:
        conn.close()
    return str((row or [''])[0] or '').strip()


# ── Photos ───────────────────────────────────────────────────────────────────

def photo_baseline_of(row: dict) -> dict:
    """A photo's baseline element: the projection the observation snapshot
    stores too (one projection, so an acknowledged version survives it)."""
    return image_snapshot_element(row)


#: Every column an existing-row photo PATCH can carry, classified once:
#: content (the one decision of the row: ``classify_photo``), fill-only (an
#: existing cloud value is never replaced), the byte attachment (storage key
#: and upload facts) and the row's structure (parent, owner filter, live
#: state). The non-content columns are sent only when they differ from the
#: row read; the EXIF-safe flag only with an attached object.
PHOTO_CONTENT_FIELDS = compare.PHOTO_FIELDS
PHOTO_FILL_ONLY_FIELDS = ('original_filename',)
_PHOTO_ATTACH_FIELDS = frozenset({
    'storage_path', 'upload_mode', 'source_width', 'source_height', 'stored_width', 'stored_height',
    'stored_bytes', 'storage_exif_safe',
})
PHOTO_STRUCTURAL_FIELDS = ('observation_id', 'user_id', 'deleted_at')


def push_linked_photo(client, img: dict, obs_cloud_id: str, payload: dict, remote_row: dict, *,
                      authority: str, chosen_local: bool = False, attached: bool = False) -> tuple[str, dict]:
    """The existing-row write of one linked photo (``push_image_metadata``):
    per-row reconciliation, then at most one version-conditional PATCH.
    Returns ``(cloud id, the body sent)`` (``{}`` when nothing was sent).

    ``payload`` is the full push payload in the cloud's representation.
    ``chosen_local``: a user's resolution chose this photo's device values
    (S4 bridge until S5's token): every differing content field is sent.
    ``attached``: the caller uploaded the object the row's key names in
    this push (its EXIF-safe flag may be sent).
    Raises :class:`ChildOpHeld` when the row is reviewed or held, or the
    row read is not this observation's live photo."""
    observation_id = _safe_int(img.get('observation_id')) or _linked_observation_id(obs_cloud_id)
    cloud_id = str(remote_row.get('id') or '').strip()
    unit = state.photo_unit(cloud_id)
    local_id = _safe_int(img.get('id')) or None
    settled = settle_outstanding(client, 'photo', unit, local_id=local_id, baseline_of=photo_baseline_of,
                                 previous_baseline=baseline_photos(obs_cloud_id).get(cloud_id))
    if settled is not None:
        remote_row = settled
    parent = str(remote_row.get('observation_id') or '').strip()
    if (parent and parent != str(obs_cloud_id or '').strip()) or str(remote_row.get('deleted_at') or '').strip():
        # Moved to another observation or deleted in the cloud since it was
        # paired: never restored or re-parented by a metadata write (the
        # pull's tombstone and pairing rules decide it).
        raise ChildOpHeld(f'{unit}: moved or deleted in the cloud; not written', reason='stale', units=[unit])
    baseline = baseline_photos(obs_cloud_id).get(cloud_id)
    decision = classify_photo(img, remote_row, baseline)
    if decision.action == REVIEW and not chosen_local:
        record_child_review(observation_id, [unit], reasons=[f'photo_{decision.reason}', *decision.fields])
        raise ChildOpHeld(f'photo {img.get("id")} (cloud {cloud_id}) changed on both sides or has no '
                          f'baseline ({", ".join(decision.fields)}); review', reason='review', units=[unit])
    content: list[str] = []
    if chosen_local and decision.action in (SEND, REVIEW, APPLY):
        content = list(decision.fields)
    elif decision.action == SEND:
        content = list(decision.fields)
    if decision.order == SEND or (chosen_local and decision.order == APPLY):
        content.append(_ORDER)
    body = {key: payload[key] for key in content if key in payload}
    for key, value in payload.items():
        if key in compare.PHOTO_FIELDS or key in ('user_id', 'deleted_at', 'storage_exif_safe'):
            continue                # owner filter; a live row only (above); the flag with an object
        if key == 'original_filename' and remote_row.get('original_filename') is not None:
            continue                # fill-only: an existing cloud file name is never replaced
        if key in remote_row and _same_raw(value, remote_row.get(key)):
            continue
        body[key] = value           # differs, or the read did not return it
    if ('storage_path' in body or attached) and 'storage_exif_safe' in payload \
            and not ('storage_path' not in body and _same_raw(payload['storage_exif_safe'],
                                                              remote_row.get('storage_exif_safe'))):
        # The flag describes the object this push attaches (``attached``: the
        # caller uploaded it, onto a key the row already holds), never one it
        # did not upload.
        body['storage_exif_safe'] = payload['storage_exif_safe']
    if not body:
        return cloud_id, {}
    send_child_patch(
        client, observation_id=observation_id, obs_cloud_id=obs_cloud_id,
        link_generation=_link_generation(observation_id), kind='photo', cloud_id=cloud_id,
        local_id=local_id, body=body, remote_row=remote_row,
        authority=RESOLUTION if chosen_local else authority,
        baseline_of=photo_baseline_of, previous_baseline=baseline,
        op_name='attach_bytes' if set(body) & {'storage_path'} else 'patch',
        # A microscope photo is an input of the mosaic and the summaries.
        pending_jobs=MEASUREMENT_JOBS if str(img.get('image_type') or '').strip().lower() == 'microscope' else (),
    )
    return cloud_id, body


def _hook_authority(local_id: int) -> str:
    """S4 bridge: inside the legacy resolution scope the post-push apply of
    a photo the resolution decides is the resolution's (its shown reviews do
    not lock it); every other photo is automatic. S5 passes the token."""
    return RESOLUTION if in_resolution_scope() and int(local_id) in _RESOLUTION_PHOTOS.get() else AUTOMATIC


def _same_raw(left, right) -> bool:
    if left is None or right is None:
        return left is None and right is None
    if isinstance(left, bool) or isinstance(right, bool):
        return bool(left) == bool(right)
    return left == right or str(left) == str(right)


def _linked_observation_id(obs_cloud_id: str) -> int:
    conn = get_connection()
    try:
        linked = state.linked_observation(conn.cursor(), str(obs_cloud_id or '').strip())
        conn.commit()
    finally:
        conn.close()
    return int(linked[0]) if linked else 0


def _link_generation(observation_id: int) -> int:
    conn = get_connection()
    try:
        row = conn.execute('SELECT sync_link_generation FROM observations WHERE id = ?',
                           (int(observation_id),)).fetchone()
        conn.commit()
    finally:
        conn.close()
    return int((row or [0])[0] or 0)


def _photo_apply(local_id: int, remote_row: dict, fields) -> tuple[list[str], list]:
    payload = _remote_image_payload(remote_row)
    columns, values = [], []
    for field in fields:
        value = payload.get(field)
        if field == 'captured_at':
            value = _cloud_image_captured_at_to_local(value)
        if field == 'calibration_uuid':
            # Local rows link calibrations by id; an unknown uuid links none.
            columns.append('calibration_id')
            values.append(_local_calibration_id_for_image({'calibration_uuid': value}))
            continue
        columns.append(field)
        values.append(value)
    return columns, values


def reconcile_cloud_photos(client, obs_cloud_id: str, obs_local_id: int, remote_rows: list[dict]) -> bool:
    """Before a post-push baseline is stored (``before_store_images``), from
    the same read: each linked photo whose cloud row changed alone gets the
    cloud values in its local row and its own baseline, in one commit; a
    photo changed on both sides, or without a baseline whose sides differ,
    is reviewed (the snapshot then keeps its baseline, or none). A cloud
    change that cannot be applied now (a write of the row is outstanding) is
    reviewed too, so the snapshot never baselines a cloud value the local
    row does not hold. Inside a user's resolution, only the photos it
    decides apply with its authority. Returns True when a local row was
    changed."""
    from database.models import ImageDB

    remote_by_id = {str(r.get('id') or '').strip(): dict(r) for r in remote_rows or [] if r}
    conn = get_connection()
    try:
        row = conn.execute('SELECT sync_link_generation, sync_edit_seq FROM observations WHERE id = ?',
                           (int(obs_local_id),)).fetchone()
        conn.commit()
    finally:
        conn.close()
    if row is None:
        return False
    generation, edit_seq = int(row[0] or 0), int(row[1] or 0)
    baselines = baseline_photos(obs_cloud_id)
    changed = False
    for image_row in ImageDB.get_images_for_observation(int(obs_local_id)):
        img = dict(image_row or {})
        cloud_id = str(img.get('cloud_id') or '').strip()
        remote = remote_by_id.get(cloud_id)
        if remote is None:
            continue
        baseline = baselines.get(cloud_id)
        decision = classify_photo(img, remote, baseline)
        unit = state.photo_unit(cloud_id)
        if decision.action == REVIEW:
            record_child_review(int(obs_local_id), [unit], reasons=[f'photo_{decision.reason}', *decision.fields])
            continue
        fields = list(decision.fields) if decision.action == APPLY else []
        if decision.order == APPLY:
            fields.append(_ORDER)
        if not fields:
            continue
        local_id = _safe_int(img.get('id'))
        columns, values = _photo_apply(local_id, remote, fields)

        def _apply(cursor, columns=columns, values=values, local_id=local_id):
            cursor.execute(f"UPDATE images SET {', '.join(f'{c} = ?' for c in columns)} WHERE id = ?",
                           [*values, local_id])
            return True

        version = remote.get('row_version')
        result = commit_child_apply(
            observation_id=int(obs_local_id), cloud_observation_id=obs_cloud_id, link_generation=generation,
            kind='photo', unit_key=unit, cloud_id=cloud_id, local_id=local_id,
            row_version=version if isinstance(version, int) else None,
            baseline=photo_baseline_of(remote), apply=_apply, authority=_hook_authority(local_id),
            edit_seq=edit_seq, expected_baseline=baseline,
        )
        if result.committed:
            changed = True
            if 'captured_at' in fields:
                # The local capture time is now the cloud's, not a pull-injected one.
                _record_pull_injected_captured_at(local_id, _remote_image_payload(remote).get('captured_at'))
            print(f'[cloud_sync] Observation {obs_local_id}: applied cloud photo values {fields} '
                  f'for cloud image {cloud_id}')
        elif result.reason in ('operation_outstanding', 'baseline_moved'):
            record_child_review(int(obs_local_id), [unit], reasons=[f'cloud_change_not_applied:{result.reason}'])
        # (Refused for an edit, a moved binding or a newer baseline: the
        # enclosing guarded commit is refused by the same change or the row
        # was decided by another commit; reviewed: the snapshot keeps the
        # reviewed row's baseline.)
    return changed


# ── Measurements ─────────────────────────────────────────────────────────────

def measurement_baseline_of(row: dict) -> dict:
    """A measurement's baseline element (the projection the observation
    snapshot stores too)."""
    return measurement_snapshot_element(row)


#: Jobs a measurement write makes owed (their inputs changed).
MEASUREMENT_JOBS = ('mosaic', 'spore_summary')


def _measurement_observation(meas: dict) -> tuple[int, str]:
    """The local observation of a measurement's photo, and its cloud id."""
    conn = get_connection()
    try:
        row = conn.execute(
            'SELECT o.id, o.cloud_id FROM images i JOIN observations o ON o.id = i.observation_id '
            'WHERE i.id = ?', (_safe_int(meas.get('image_id')),),
        ).fetchone()
        conn.commit()
    finally:
        conn.close()
    return (int(row[0]), str(row[1] or '').strip()) if row else (0, '')


def push_linked_measurement(client, meas: dict, cloud_image_id: str, payload: dict, remote_row: dict, *,
                            authority: str, chosen_local: bool = False) -> tuple[str, dict]:
    """The existing-row write of one linked measurement: its one decision
    (``measurement_decision.classify_measurement``), then at most one
    version-conditional PATCH under an operation record. Returns ``(cloud
    id, the body sent)`` (``{}`` when nothing was sent).

    ``payload`` is the full push payload in the cloud's representation.
    ``chosen_local``: a user's resolution chose this measurement's device
    values (S4b bridge until S5's token): every differing content field is
    sent, under the resolution's authority. Raises :class:`ChildOpHeld` when
    the row is reviewed or held."""
    from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_NONE as M_NONE
    from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_REVIEW as M_REVIEW
    from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_SEND as M_SEND
    from utils.cloud_sync_impl.measurement_decision import classify_measurement

    cloud_id = str(remote_row.get('id') or '').strip()
    unit = state.measurement_unit(cloud_id)
    local_id = _safe_int(meas.get('id')) or None
    observation_id, obs_cloud_id = _measurement_observation(meas)
    if not observation_id or not obs_cloud_id:
        raise ChildOpHeld(f'{unit}: its observation is not linked; not written', reason='binding', units=[unit])
    settled = settle_outstanding(client, 'measurement', unit, local_id=local_id,
                                 baseline_of=measurement_baseline_of,
                                 previous_baseline=baseline_measurements(obs_cloud_id).get(cloud_id))
    if settled is not None:
        remote_row = settled
    baseline = baseline_measurements(obs_cloud_id).get(cloud_id)
    decision = classify_measurement(meas, remote_row, baseline, cloud_image_id=cloud_image_id)
    if decision.action == M_REVIEW and not chosen_local:
        record_child_review(observation_id, [unit], reasons=[f'measurement_{decision.reason}', *decision.fields])
        raise ChildOpHeld(f'measurement {meas.get("id")} (cloud {cloud_id}) changed on both sides or has no '
                          f'baseline ({", ".join(decision.fields)}); review', reason='review', units=[unit])
    if decision.action not in (M_SEND, M_NONE) and not chosen_local:
        return cloud_id, {}         # a cloud change: the pull applies it
    content = decision.fields if (decision.action == M_SEND or chosen_local) else ()
    body = {key: payload[key] for key in content if key in payload}
    for key in ('gallery_rotation', 'image_key', 'thumb_key'):
        # Presentation and the media keys follow a content write, or fill a
        # key the photo's storage key now names (never a decision).
        if key not in payload or (key == 'gallery_rotation' and not body):
            continue
        if key in remote_row and _same_raw(payload[key], remote_row.get(key)):
            continue
        if key != 'gallery_rotation' and key not in remote_row:
            continue
        body[key] = payload[key]
    if not body:
        return cloud_id, {}
    send_child_patch(
        client, observation_id=observation_id, obs_cloud_id=obs_cloud_id,
        link_generation=_link_generation(observation_id), kind='measurement', cloud_id=cloud_id,
        local_id=local_id, body=body, remote_row=remote_row, authority=RESOLUTION if chosen_local else authority,
        baseline_of=measurement_baseline_of, previous_baseline=baseline, pending_jobs=MEASUREMENT_JOBS,
    )
    return cloud_id, body


def restore_photo_row(client, observation_id: int, obs_cloud_id: str, cloud_id: str) -> dict | None:
    """Restore a measured photo's cloud row an older build soft-deleted (the
    measurement repair, W15): one version-conditional PATCH of
    ``deleted_at`` under an operation record, so it waits for the photo's
    review and the privacy hold like any child write. Returns the row
    (``None`` when it is gone); a row moved to another observation, or one
    that changed since the read, is not restored (``ChildOpHeld``)."""
    unit = state.photo_unit(cloud_id)
    current = _read_row(client, 'photo', cloud_id)
    if current is None:
        return None
    if not str(current.get('deleted_at') or '').strip():
        return current
    if str(current.get('observation_id') or '').strip() != str(obs_cloud_id or '').strip():
        raise ChildOpHeld(f'{unit}: moved to another observation; not restored', reason='stale', units=[unit])
    precondition, expected = _precondition(current)
    if not precondition:
        raise ChildOpHeld(f'{unit}: read without a version or timestamp; not restored', reason='precondition',
                          units=[unit])
    op = child_writer.authorize_child(
        observation_id=int(observation_id), cloud_observation_id=obs_cloud_id,
        link_generation=_link_generation(int(observation_id)), kind='photo', unit_key=unit, op='patch',
        authority=AUTOMATIC, expected_row_version=expected, sent={'deleted_at': None},
        before={key: current.get(key) for key in current}, precondition=precondition,
    )
    returned = _returned_row(_send(client, op, cloud_id), current, op.sent)
    if returned is None:
        _review_and_hold(op, 'changed_during_write', 'changed in the cloud since it was read; not restored')
    _acknowledge(op, returned, cloud_id=cloud_id, local_id=None, baseline_of=photo_baseline_of,
                 previous_baseline=baseline_photos(obs_cloud_id).get(cloud_id))
    return returned
