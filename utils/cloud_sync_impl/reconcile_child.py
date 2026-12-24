"""Per-row child reconciliation (desktop sync executor redesign §3.3, S4).

One linked photo at a time, acting on its one decision
(``photo_decision.classify_photo``: none, send, apply or review):

* ``send``   — one version-conditional PATCH of the changed fields, under a
  persisted operation record (``child_writer.authorize_child``),
  acknowledged by the committer; the row's new baseline is its old one with
  only the sent fields taken from the returned row;
* ``apply``  — the cloud's values are committed into the local row with
  the baseline, no cloud write (``child_reconcile``, from the
  observation's one inventory read);
* ``review`` — one review of that row (``photo:<cloud id>``), nothing sent
  or applied.

A lost answer is settled from the operation record and a new read, never
from the local diff (§6 "Lost answer with B"): the sent values with
nothing else changed mean it landed; a version that a landed write would
have moved, unchanged over the old values, means it did not land, and it is
delivered again with the same fields and precondition (never abandoned
while a delivery can still land: an unmoved version alone does not prove
that it will not); a write of unversioned columns only (a storage key, upload facts, measurement media
keys) over the old values is uncertain, held and reported, never resent;
anything else (a revert included) is a review.

D6 option B is required (redesign §11, R1): every row read carries its
``row_version`` and every write is pinned to it; there is no fallback.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from database import observation_sync_state as state
from database.schema import get_connection

import utils.cloud_sync_impl.reconciliation.compare as compare
import utils.cloud_sync_impl.child_writer as child_writer
from utils.cloud_sync_impl.baseline import image_snapshot_element, measurement_snapshot_element
from utils.cloud_sync_impl.calibrations import _local_calibration_id_for_image
from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.errors import CloudUploadRefusedError, CloudWriteRejectedError
from utils.cloud_sync_impl.image_payloads import _remote_image_payload
from utils.cloud_sync_impl.progress import _cloud_sync_current_summary, _increment_sync_summary
from utils.cloud_sync_impl.photo_decision import (  # noqa: F401  (the decision this module acts on)
    REVIEW,
    SEND,
    _ORDER,
    classify_photo,
)
from utils.cloud_sync_impl.reconciliation.values import _cloud_image_captured_at_to_local
from utils.cloud_sync_impl.sync_commit import (
    AUTOMATIC,
    abandon_child_op,
    complete_unsent_removal,
    drop_moved_removal,
    acknowledge_child_op,
    hold_child_op_uncertain,
    record_child_review,
)
from utils.cloud_sync_impl.sync_writer import ChildOp, ChildOpHeld, WriteNoAnswerError


def _baseline_children(obs_cloud_id: str, kind: str) -> dict[str, dict]:
    """The per-row child baselines of one kind of the observation linked to
    ``obs_cloud_id`` (``child_sync_baselines``), by cloud id."""
    conn = get_connection()
    try:
        cursor = conn.cursor()
        linked = state.linked_observation(cursor, str(obs_cloud_id or '').strip())
        rows = state.child_baselines(cursor, int(linked[0]), kind) if linked else {}
        conn.commit()
    finally:
        conn.close()
    return rows


def baseline_photos(obs_cloud_id: str) -> dict[str, dict]:
    """The acknowledged photo baselines of the observation linked to
    ``obs_cloud_id``, by photo cloud id."""
    return _baseline_children(obs_cloud_id, 'photo')


def baseline_measurements(obs_cloud_id: str) -> dict[str, dict]:
    """The acknowledged measurement baselines of the observation linked to
    ``obs_cloud_id``, by measurement cloud id."""
    return _baseline_children(obs_cloud_id, 'measurement')


def baseline_of_kind(kind: str):
    """The baseline projection of a child row of ``kind``."""
    return photo_baseline_of if kind == 'photo' else measurement_baseline_of


def baselines_of_kind(kind: str, obs_cloud_id: str) -> dict[str, dict]:
    return baseline_photos(obs_cloud_id) if kind == 'photo' else baseline_measurements(obs_cloud_id)


# ── The cloud write of one row ───────────────────────────────────────────────

def _precondition(remote_row: dict, unit: str) -> tuple[str, int]:
    """The PATCH precondition that pins the row read: its ``row_version``
    (D6 option B). A row read without one is never written (``ChildOpHeld``)."""
    version = remote_row.get('row_version')
    if isinstance(version, int) and not isinstance(version, bool):
        return f'row_version=eq.{version}', version
    raise ChildOpHeld(f'{unit}: the row was read without its version; not written', reason='precondition',
                      units=[unit])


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


def _sent_landed(kind: str, sent: dict, before: dict, current: dict) -> bool:
    """The row holds the sent values and nothing else (content, parent,
    live state) changed against the row as read before the write."""
    fields = compare.PHOTO_FIELDS if kind == 'photo' else compare.MEASUREMENT_FIELDS
    for key, value in (sent or {}).items():
        if key in fields:
            if not compare.same(kind, key, value, current.get(key)):
                return False
        elif key == 'deleted_at' and key in current:
            if (value is None) != (current.get(key) is None):
                return False        # a removal or restore is its live state, not its exact time
        elif key in current and not _same_text(value, current.get(key)):
            return False            # (a column the read did not return proves nothing)
    if kind == 'photo' and set(sent or {}) & _PHOTO_ATTACH_FIELDS and 'storage_path' not in (sent or {}) \
            and 'storage_path' in before and 'storage_path' in current \
            and not _same_text(before.get('storage_path'), current.get('storage_path')):
        return False                # upload facts of another object than the one the write was pinned to
    rest = {key: value for key, value in before.items() if key not in (sent or {})}
    return _content_unchanged(kind, rest, current)


#: The columns D6 does not version (sporely-web ``20261218120000``,
#: ``private.observation_images_row_version`` and
#: ``private.spore_measurements_row_version``): a write of only these leaves
#: ``row_version`` alone, so an unchanged version proves nothing about it.
_UNVERSIONED_CHILD_COLUMNS = {
    'photo': frozenset({
        'id', 'user_id', 'created_at', 'updated_at', 'desktop_id', 'sync_key', 'row_version',
        'media_version', 'canonical_bucket', 'storage_path', 'original_storage_path', 'storage_exif_safe',
        'upload_mode', 'source_width', 'source_height', 'stored_width', 'stored_height', 'stored_bytes',
        'purged_at', 'purge_attempted_at', 'purge_error', 'purge_accounting_bytes', 'purge_claimed_at',
        'purge_retirement_id',
    }),
    'measurement': frozenset({'id', 'user_id', 'desktop_id', 'sync_key', 'row_version', 'image_key', 'thumb_key'}),
}


def _sends_versioned(op: ChildOp) -> bool:
    """Whether the write sends a column D6 versions (a deletion is the whole
    row's)."""
    return op.op == 'delete' or any(key not in _UNVERSIONED_CHILD_COLUMNS[op.kind] for key in (op.sent or {}))


def _pin_unmoved(op: ChildOp, current: dict) -> bool:
    """Whether the row's version shows that no delivery of ``op`` landed: it
    is still the version the write was pinned to, and the write sends a
    versioned column the row does not hold (landed, it would have moved the
    version)."""
    if current.get('row_version') != op.expected_row_version:
        return False
    if op.op == 'delete':
        return True                 # the row is still there, unchanged
    fields = compare.PHOTO_FIELDS if op.kind == 'photo' else compare.MEASUREMENT_FIELDS
    return any(
        key not in _UNVERSIONED_CHILD_COLUMNS[op.kind] and key in current
        and not (compare.same(op.kind, key, value, current.get(key)) if key in fields
                 else _same_text(value, current.get(key)))
        for key, value in (op.sent or {}).items()
    )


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
                     baseline_of, previous_baseline: dict | None, op_name: str = 'patch') -> dict:
    """Authorize, send once and acknowledge one version-conditional PATCH
    of one child row; returns the acknowledged row.

    ``baseline_of(row)`` is the baseline projection of a row; the row's new
    baseline is ``previous_baseline`` with only the sent fields taken from
    the acknowledged row (V6: a baseline is what an acknowledged write sent,
    never a cloud value nobody applied locally). A row without one gets none
    from a write: only a classified read (``_keep_child_baseline_current``),
    a create or an apply establishes a baseline. A zero-row answer is read again before anything is
    decided; a definite refusal abandons the operation; no answer leaves it
    outstanding for the next sync to settle."""
    unit = state.photo_unit(cloud_id) if kind == 'photo' else state.measurement_unit(cloud_id)
    precondition, expected = _precondition(remote_row, unit)
    before = {key: remote_row.get(key) for key in remote_row}
    op = child_writer.authorize_child(
        observation_id=observation_id, cloud_observation_id=obs_cloud_id, link_generation=link_generation,
        kind=kind, unit_key=unit, op=op_name, authority=authority, account=client.user_id,
        expected_row_version=expected, sent=dict(body), before=before, precondition=precondition,
        local_id=local_id,
    )
    return _deliver(client, op, cloud_id=cloud_id, local_id=local_id, remote_row=remote_row,
                    baseline_of=baseline_of, previous_baseline=previous_baseline)


def _acknowledged_baseline(kind: str, previous: dict | None, projection: dict, sent: dict
                           ) -> tuple[dict | None, bool]:
    """The baseline after an acknowledged write: ``previous`` with the sent
    fields and the non-content columns taken from the acknowledged row's
    ``projection``; ``True`` when that equals the whole acknowledged row.
    ``None`` without a previous one: the write (an anchor's purpose, a
    restore) says nothing about the row's other fields, so a disagreement
    in them is still a review, never this desktop's to send."""
    if previous is None:
        return None, False
    content = set(compare.PHOTO_FIELDS if kind == 'photo' else compare.MEASUREMENT_FIELDS)
    merged = dict(previous)
    for key, value in projection.items():
        if key not in content or key in (sent or {}):
            merged[key] = value
    full = all(compare.same(kind, key, merged.get(key), projection.get(key)) for key in content if key in projection)
    return merged, full


def _acknowledge(op: ChildOp, row: dict, *, cloud_id: str, local_id: int | None, baseline_of,
                 previous_baseline: dict | None) -> None:
    version = row.get('row_version')
    baseline, full = _acknowledged_baseline(op.kind, previous_baseline, baseline_of(row), op.sent)
    acknowledge_child_op(
        op, baseline=baseline, row_version=version if isinstance(version, int) and full else None,
        cloud_id=cloud_id, local_id=local_id,
    )


def _acknowledge_deletion(op: ChildOp, cloud_id: str) -> dict:
    """The row is gone: its record, its queued deletion and its baseline end."""
    acknowledge_child_op(op, baseline=None, row_version=None, cloud_id=cloud_id, local_id=None)
    return {}


def _review_and_hold(op: ChildOp, reason: str, message: str):
    """End the operation and review the row, in one commit, whatever the
    authority (a resolution's write the cloud reverted is decided again)."""
    abandon_child_op(op, review_reasons=[reason])
    raise ChildOpHeld(f'{op.unit_key}: {message}', reason='review', units=[op.unit_key])


def _send(client, op: ChildOp, cloud_id: str):
    try:
        if op.op == 'delete':
            return client._delete(_row_path(client, op, cloud_id), op=op)
        return client._patch(_row_path(client, op, cloud_id), dict(op.sent), op=op, returning=True)
    except WriteNoAnswerError:
        raise                       # outstanding: the next sync settles it from the record
    except (CloudWriteRejectedError, CloudUploadRefusedError) as exc:
        if int(op.delivery or 1) > 1:
            # A refused resend says nothing about the earlier, unanswered
            # delivery, which can still commit: the record stays.
            raise ChildOpHeld(f'{op.unit_key}: an unanswered write may still land; held ({exc})',
                              reason='in_flight', units=[op.unit_key]) from exc
        # A definite refusal of the only delivery: nothing landed; the next
        # sync classifies the values as they are then (unless another
        # delivery was made meanwhile: the record stays for it).
        abandon_child_op(op, expect_delivery=1)
        raise


def _deliver(client, op: ChildOp, *, cloud_id: str, local_id: int | None, remote_row: dict, baseline_of,
             previous_baseline: dict | None = None) -> dict:
    returned = _returned_row(_send(client, op, cloud_id), remote_row, op.sent)
    if returned is not None and op.op == 'delete':
        return _acknowledge_deletion(op, cloud_id)
    if returned is not None:
        _acknowledge(op, returned, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                     previous_baseline=previous_baseline)
        return returned
    # Zero rows: the row moved since the read (its version, parent, live
    # state, or an unversioned key the write is pinned to). The record stays
    # until the new read decides (a crash in between leaves it for the next
    # sync).
    current = _read_row(client, op.kind, cloud_id)
    if current is None and op.op == 'delete':
        return _acknowledge_deletion(op, cloud_id)      # gone: this deletion or another's
    if current is None:
        abandon_child_op(op)
        raise ChildOpHeld(f'{op.unit_key}: the cloud row is gone; not written', reason='stale',
                          units=[op.unit_key])
    if op.op != 'delete' and _sent_landed(op.kind, op.sent, op.before, current):
        # The row holds what this write sends and nothing else moved (an
        # earlier delivery landed, or the row already held it).
        _acknowledge(op, current, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                     previous_baseline=previous_baseline)
        return current
    # Someone else changed the row (its content, or a storage or media key
    # this write is pinned to): the user decides.
    _review_and_hold(op, 'changed_during_write', 'changed in the cloud since it was read; not written')


def settle_outstanding(client, kind: str, unit_key: str, *, local_id: int | None, baseline_of,
                       previous_baseline: dict | None = None) -> dict | None:
    """Settle the row's outstanding operation, if any, from its record and a
    new read (§6), never from the local diff. Returns the row as it is
    afterwards (``None`` when it has none in the cloud).

    The sent values with nothing else changed: acknowledged (an uncertain
    operation too, once a read shows it landed). The old values under a
    version a landed write would have moved: not landed yet, delivered
    again with the same fields and precondition (at most one delivery
    lands). If that delivery cannot be authorized now (a review, the privacy
    hold, a moved photo), the record stays and the row is held while an
    earlier delivery may still commit (``IN_FLIGHT_BOUND`` after the latest
    one left); after that it is proven undelivered, abandoned, and the row
    is decided afresh. The
    old values after a write of unversioned columns only (a storage key,
    upload facts, measurement media keys), whatever the version did: may be
    a revert, uncertain, held and reported, never resent
    (:class:`ChildOpHeld`). Anything else (a moved version over the old
    values of a versioned write is a revert): reviewed."""
    conn = get_connection()
    try:
        record = state.load_child_op(conn.cursor(), kind, unit_key)
        conn.commit()
    finally:
        conn.close()
    if record is None:
        return None
    op = ChildOp.from_record(record)
    _same_account(client, op)
    local_id = op.local_id if op.local_id is not None else local_id
    cloud_id = unit_key.split(':', 1)[1]
    # (Taken before the read: only a read started after every delivery's
    # in-flight bound proves that none of them landed later.)
    read_started = datetime.now(timezone.utc)
    current = _read_row(client, kind, cloud_id)
    if current is None:
        if op.op == 'delete':
            _acknowledge_deletion(op, cloud_id)
        else:
            abandon_child_op(op)
        return None
    if op.op != 'delete' and _sent_landed(kind, op.sent, op.before, current):
        _acknowledge(op, current, cloud_id=cloud_id, local_id=local_id, baseline_of=baseline_of,
                     previous_baseline=previous_baseline)
        return current
    if record.get('state') == 'uncertain':
        raise ChildOpHeld(f'{unit_key}: the outcome of an earlier write is uncertain; held',
                          reason='uncertain', units=[unit_key])
    if _pin_unmoved(op, current) and _content_unchanged(kind, op.before, current):
        # Not landed yet, which is no proof that it never will: an unanswered
        # request can still commit after this read (R0 challenge, in-flight
        # PATCH). Sent again with the same precondition, at most one of its
        # deliveries lands (the first moves the version the others pin).
        if _in_flight_bound_passed(record, at=read_started):
            # Read after no delivery of it could commit any more: it never
            # landed. The record ends (only if no delivery was made since it
            # was loaded) and the caller decides the row afresh.
            if abandon_child_op(op, expect_delivery=record.get('delivery'),
                                expect_sent_at=record.get('sent_at')).committed:
                return current
            raise ChildOpHeld(f'{unit_key}: its earlier write was delivered again meanwhile; held',
                              reason='in_flight', units=[unit_key])
        try:
            resent = child_writer.authorize_child(
                observation_id=op.observation_id, cloud_observation_id=_obs_cloud_id(op.observation_id),
                link_generation=op.link_generation, kind=kind, unit_key=unit_key, op=op.op,
                authority=op.authority, account=client.user_id, expected_row_version=op.expected_row_version,
                sent=op.sent, before=op.before, precondition=op.precondition, resend=op, local_id=local_id,
            )
        except ChildOpHeld as exc:
            # It cannot be sent now and may still land: the record stays,
            # and the row with it, until a read shows it or it can no longer
            # commit.
            raise ChildOpHeld(f'{unit_key}: an unanswered write may still land; held ({exc})',
                              reason='in_flight', units=[unit_key]) from exc
        return _deliver(client, resent, cloud_id=cloud_id, local_id=local_id, remote_row=current,
                        baseline_of=baseline_of, previous_baseline=previous_baseline)
    if _content_unchanged(kind, op.before, current) and (
            not _sends_versioned(op) or current.get('row_version') == op.expected_row_version):
        # A write of unversioned columns only (its outcome moves no version,
        # so another writer's version bump proves nothing about it): the old
        # values may mean never landed, or landed and reverted. Uncertain.
        hold_child_op_uncertain(op)
        raise ChildOpHeld(f'{unit_key}: the outcome of an earlier write is uncertain; held',
                          reason='uncertain', units=[unit_key])
    # Changed by someone else (a revert included): the user decides.
    _review_and_hold(op, 'changed_after_lost_answer', 'changed in the cloud after an unanswered write; review')


#: How long after its latest delivery left an unanswered child request can
#: still commit: far beyond the server's statement timeout and the gateway's
#: request timeout (seconds to a few minutes). Past it, an unmoved version
#: proves that no delivery landed or will.
IN_FLIGHT_BOUND = timedelta(minutes=15)


def _in_flight_bound_passed(record: dict, *, at: datetime) -> bool:
    """Whether ``at`` (when a read started) is past the in-flight bound of
    the operation's latest delivery (``sent_at``, stamped as each request is
    handed to the transport)."""
    try:
        sent_at = datetime.fromisoformat(str(record.get('sent_at') or ''))
    except ValueError:
        return False
    if sent_at.tzinfo is None:
        sent_at = sent_at.replace(tzinfo=timezone.utc)
    return at - sent_at > IN_FLIGHT_BOUND


def _same_account(client, op: ChildOp) -> None:
    """Only the account an operation was recorded for reads its row to
    settle it or sends it again (another account's read would not see the
    row, which is no evidence)."""
    if op.account != str(getattr(client, 'user_id', '') or '').strip():
        raise ChildOpHeld(f'{op.unit_key}: its earlier write was made for another account; held',
                          reason='account', units=[op.unit_key])


def settle_child_ops(client, observation_id: int, obs_cloud_id: str) -> tuple[list[str], bool]:
    """Settle every outstanding child operation of an observation before
    anything else of it is sent (the record decides, §6). Returns the
    messages of rows left held (uncertain, or reviewed by the evidence) and
    whether the observation's work stops here (a resend got no answer: its
    record stays for the next sync and nothing else of the observation goes
    in this sync)."""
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
        except WriteNoAnswerError as exc:
            # A resend got no answer either: its record stays for the next
            # sync, and this observation's other records wait with it (R2a
            # part 2 round 2 item 9); other observations go on.
            held.append(f'obs {observation_id}: {record["unit_key"]} got no answer again; settled by the next sync '
                        f'({exc})')
            return held, True
    return held, False


def settle_create(client, record: dict) -> str | None:
    """Settle an outstanding child create from its record and its key
    (redesign §2 "uncertain outcome"): never sent (``authorized``): it
    ends; a row carrying its ``sync_key``: the local row is linked to it in
    the commit that ends the record. When the row is this create's (it holds
    the values sent, or the storage key this create reserved), the baseline is
    what was sent, so a change made since is its own side's change, a removal
    or a new order in the cloud included. Else (an earlier upload, by a
    database restored from a backup since, or a photo whose file was replaced)
    it gets no baseline: a value that differs is reviewed. No such row:
    uncertain, held and reported (returns the message), never sent again
    automatically."""
    from utils.cloud_sync_impl.child_identity import read_child_rows

    op = ChildOp.from_record(record)
    try:
        _same_account(client, op)
    except ChildOpHeld as exc:
        return str(exc)
    if record.get('state') == 'authorized':
        abandon_child_op(op)
        return None
    table = 'observation_images' if op.kind == 'photo' else 'spore_measurements'
    rows = read_child_rows(client, table, f'sync_key=eq.{op.sync_key}', limit=2)
    if rows:
        row = rows[0]
        version = row.get('row_version')
        as_sent = _content_unchanged(op.kind, op.sent, row)
        same_object = op.kind == 'photo' and _same_text(row.get('storage_path'), op.sent.get('storage_path'))
        acknowledge_child_op(
            op, baseline=baseline_of_kind(op.kind)({**row, **op.sent, 'storage_path': row.get('storage_path')})
            if as_sent or same_object else None,
            row_version=version if isinstance(version, int) and as_sent else None,
            cloud_id=str(row.get('id')), local_id=op.local_id, link=True,
            seen_file=_photo_file_generation(op.local_id) if op.kind == 'photo' and not same_object else None)
        _increment_sync_summary(_cloud_sync_current_summary(),
                                'images_adopted' if op.kind == 'photo' else 'measurements_adopted')
        return None
    if record.get('state') != 'uncertain':
        hold_child_op_uncertain(op)
    return (f'{op.unit_key}: its create got no answer and no cloud row carries its sync key; '
            f'uncertain, held (Upload again sends it once more)')


def _photo_file_generation(image_id: int | None) -> dict:
    """The photo's file now, as a receipt; ``unread`` when it cannot be read
    (``image_push.same_generation``)."""
    conn = get_connection()
    try:
        row = conn.execute('SELECT filepath, original_filepath FROM images WHERE id = ?', (image_id,)).fetchone()
        conn.commit()
    finally:
        conn.close()
    return (state.file_generation_now(row[0] or row[1]) if row is not None else None) or {'unread': True}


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
                      authority: str, attached: bool = False) -> tuple[str, dict]:
    """The existing-row write of one linked photo (``push_image_metadata``):
    per-row reconciliation, then at most one version-conditional PATCH.
    Returns ``(cloud id, the body sent)`` (``{}`` when nothing was sent).

    ``payload`` is the full push payload in the cloud's representation.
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
    if decision.action == REVIEW:
        record_child_review(observation_id, [unit], reasons=[f'photo_{decision.reason}', *decision.fields])
        raise ChildOpHeld(f'photo {img.get("id")} (cloud {cloud_id}) changed on both sides or has no '
                          f'baseline ({", ".join(decision.fields)}); review', reason='review', units=[unit])
    content: list[str] = []
    if decision.action == SEND:
        content = list(decision.fields)
    if decision.order == SEND:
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
        authority=authority,
        baseline_of=photo_baseline_of, previous_baseline=baseline,
        op_name='attach_bytes' if set(body) & {'storage_path'} else 'patch',
    )
    return cloud_id, body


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


# ── Measurements ─────────────────────────────────────────────────────────────

def measurement_baseline_of(row: dict) -> dict:
    """A measurement's baseline element (the projection the observation
    snapshot stores too)."""
    return measurement_snapshot_element(row)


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
                            authority: str) -> tuple[str, dict]:
    """The existing-row write of one linked measurement: its one decision
    (``measurement_decision.classify_measurement``), then at most one
    version-conditional PATCH under an operation record. Returns ``(cloud
    id, the body sent)`` (``{}`` when nothing was sent).

    ``payload`` is the full push payload in the cloud's representation.
    Raises :class:`ChildOpHeld` when the row is reviewed or held."""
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
    if decision.action == M_REVIEW:
        record_child_review(observation_id, [unit], reasons=[f'measurement_{decision.reason}', *decision.fields])
        raise ChildOpHeld(f'measurement {meas.get("id")} (cloud {cloud_id}) changed on both sides or has no '
                          f'baseline ({", ".join(decision.fields)}); review', reason='review', units=[unit])
    if decision.action not in (M_SEND, M_NONE):
        return cloud_id, {}         # a cloud change: the pull applies it
    content = decision.fields if decision.action == M_SEND else ()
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
        local_id=local_id, body=body, remote_row=remote_row, authority=authority,
        baseline_of=measurement_baseline_of, previous_baseline=baseline,
    )
    return cloud_id, body


#: What became of one queued photo removal (``send_photo_tombstone``).
TOMBSTONE_SENT, TOMBSTONE_NOTHING, TOMBSTONE_MOVED = 'sent', 'nothing', 'moved'


def send_photo_tombstone(client, tombstone: dict) -> str:
    """Remove one photo the user deleted here from the cloud (its queued
    record, ``image_tombstones``): one PATCH of ``deleted_at`` pinned to the
    row's version and the parent it was queued under, as a child operation
    of the live observation linked to that parent (its reviews and privacy
    hold apply). Returns ``TOMBSTONE_SENT`` when the removal was written
    (its queue entry is completed in the acknowledging commit),
    ``TOMBSTONE_NOTHING`` when there is nothing to write (the row is gone or
    already removed) and ``TOMBSTONE_MOVED`` when the photo now belongs to
    another observation (no longer this removal's). A row the cloud changed
    since this desktop last acknowledged it is reviewed, never removed
    unseen. Only the user's own removal (``intent = 'local'``) is ever
    sent (``push_observation_photo_removals``). Raises :class:`ChildOpHeld` when it waits."""
    from utils.cloud_sync_impl.observation_delete import pending_observation_delete_ids

    cloud_id = str(tombstone.get('deleted_cloud_id') or '').strip()
    unit = state.photo_unit(cloud_id)
    parent = str(tombstone.get('deleted_observation_cloud_id') or '').strip()
    observation_id = _linked_observation_id(parent) if parent else 0
    local_parent = _safe_int(tombstone.get('local_observation_id'))
    if not parent and local_parent:
        parent = _obs_cloud_id(local_parent)
        observation_id = _linked_observation_id(parent) if parent else 0
    if observation_id:
        settled = settle_outstanding(client, 'photo', unit, local_id=None, baseline_of=photo_baseline_of,
                                     previous_baseline=baseline_photos(parent).get(cloud_id))
        if settled is not None and settled.get('deleted_at') is not None:
            return TOMBSTONE_SENT
    current = _read_row(client, 'photo', cloud_id)
    if current is None or current.get('deleted_at') is not None:
        return TOMBSTONE_NOTHING    # nothing to remove (never a no-op write)
    current_parent = str(current.get('observation_id') or '').strip()
    if parent and current_parent != parent:
        print(f'[cloud_sync] {unit}: moved to another observation since it was removed here; '
              f'its removal is not sent', flush=True)
        return TOMBSTONE_MOVED
    if not observation_id:
        if current_parent and current_parent in pending_observation_delete_ids(client):
            raise ChildOpHeld(f'{unit}: removed with its observation, whose cloud delete is pending',
                              reason='binding', units=[unit])
        raise ChildOpHeld(f'{unit}: its observation is not linked here; not removed', reason='binding',
                          units=[unit])
    precondition, expected = _precondition(current, unit)
    changed = _changed_since_acknowledged(observation_id, 'photo', cloud_id, current)
    if changed:
        # The cloud changed the photo since this desktop last acknowledged
        # it (the version the local deletion was decided against): both
        # sides changed it, so the user decides.
        record_child_review(observation_id, [unit], reasons=['photo_removed_here_changed_in_cloud'])
        raise ChildOpHeld(f'{unit}: removed here and changed in the cloud since the last sync; review',
                          reason='review', units=[unit])
    deleted_at = str(tombstone.get('deleted_at') or '').strip() or datetime.now(timezone.utc).isoformat()
    op = child_writer.authorize_child(
        observation_id=observation_id, cloud_observation_id=parent,
        link_generation=_link_generation(observation_id), kind='photo', unit_key=unit, op='tombstone',
        authority=AUTOMATIC, account=client.user_id, expected_row_version=expected,
        sent={'deleted_at': deleted_at}, before={key: current.get(key) for key in current},
        precondition=precondition,
    )
    _deliver(client, op, cloud_id=cloud_id, local_id=None, remote_row=current, baseline_of=photo_baseline_of,
             previous_baseline=baseline_photos(parent).get(cloud_id))
    return TOMBSTONE_SENT


def _changed_since_acknowledged(observation_id: int, kind: str, cloud_id: str, current: dict) -> bool | None:
    """Whether the cloud row moved since this desktop last acknowledged it:
    its acknowledged ``row_version`` when the baseline has one, else its
    content against the baseline. ``None``: no baseline (no evidence either
    way)."""
    conn = get_connection()
    try:
        row = state.child_baseline_row(conn.cursor(), int(observation_id), kind, str(cloud_id))
        conn.commit()
    finally:
        conn.close()
    if not row:
        return None
    snapshot, version = row[0], row[1]
    if isinstance(version, int) and not isinstance(version, bool):
        return version != current.get('row_version')
    return not _content_unchanged(kind, dict(snapshot or {}), current)


def send_measurement_deletion(client, observation_id: int, obs_cloud_id: str, deletion: dict, remote: dict,
                              *, photo_live: bool = True) -> bool:
    """Delete one measurement the user deleted here from the cloud (its
    queued record, ``measurement_tombstones``): one DELETE pinned to the
    version and the photo of ``remote``, the row as this pass read it, as a
    child operation of the observation (its reviews and the privacy hold
    apply); the queue entry ends in the acknowledging commit. A row that
    changed in the cloud since this desktop acknowledged it, or sits on
    another photo than when it was deleted, or was never acknowledged here,
    is reviewed, never deleted unseen; under a photo removed in the cloud
    (``photo_live``), where no dialog shows it, it waits until the photo is
    restored or purged (``False``). Raises :class:`ChildOpHeld` when it
    waits for something else."""
    cloud_id = str(remote.get('id') or '').strip()
    unit = state.measurement_unit(cloud_id)
    precondition, expected = _precondition(remote, unit)
    if _changed_since_acknowledged(observation_id, 'measurement', cloud_id, remote) is not False or str(remote.get('image_id') or '').strip() != deletion['image_cloud_id']:
        if not photo_live:
            return False
        record_child_review(observation_id, [unit], reasons=['measurement_deleted_here_changed_in_cloud'])
        raise ChildOpHeld(f'{unit}: deleted here and changed in the cloud since the last sync; review',
                          reason='review', units=[unit])
    op = child_writer.authorize_child(
        observation_id=observation_id, cloud_observation_id=obs_cloud_id,
        link_generation=_link_generation(observation_id), kind='measurement', unit_key=unit, op='delete',
        authority=AUTOMATIC, account=client.user_id, expected_row_version=expected, sent={},
        before=dict(remote), precondition=precondition,
    )
    _deliver(client, op, cloud_id=cloud_id, local_id=None, remote_row=remote, baseline_of=measurement_baseline_of)
    return True


def push_observation_photo_removals(client, observation_id: int, obs_cloud_id: str) -> list[str]:
    """Send the queued removals of one observation's photos (the record the
    local deletion writes, ``image_tombstones``, queued under this
    observation or its cloud id), one row at a time, as child operations: a
    PATCH of ``deleted_at`` pinned to the row's ``row_version`` and its
    parent, under the review lock and privacy hold, recorded before it is
    sent and settled from that record (redesign §11.4 R2a; R1 review item 2,
    S4b 2.3). Part of the observation's own push (one photo's timeout stops
    only this observation); the quiet sync selects an observation with a
    queued removal. A row already removed in the cloud is acknowledged with
    no write; one moved to another observation is not this removal's.
    Returns warnings; held rows stay queued."""
    from database.models import list_pending_image_tombstones, mark_image_tombstone_synced
    from utils.cloud_sync_impl.anchors import _cancel_microscope_anchor_tombstones
    from utils.cloud_sync_impl.capabilities import _owner_sync_parents_supported
    from utils.cloud_sync_impl.errors import is_cloud_auth_error, is_cloud_temporary_unavailable_error
    from utils.cloud_sync_impl.image_policy import (
        microscope_image_requires_owner_sync_anchor,
        microscope_image_requires_public_spore_anchor,
    )

    warnings: list[str] = []
    bound = _bound_account()
    if bound and bound != str(getattr(client, 'user_id', '') or '').strip():
        # Another account's client: its reads would not see this database's
        # photos, which is no evidence that they are gone.
        return ['photo removals not sent: the signed-in account is not the one this database syncs with']
    sent = 0
    for tombstone in list_pending_image_tombstones():
        cloud_image_id = str(tombstone.get('deleted_cloud_id') or '').strip()
        if not cloud_image_id or not (
                _safe_int(tombstone.get('local_observation_id')) == int(observation_id)
                or str(tombstone.get('deleted_observation_cloud_id') or '').strip() == str(obs_cloud_id or '').strip()):
            continue
        if str(tombstone.get('intent') or '') != 'local':
            # Not the user's removal here (observed, or of unknown origin: an
            # older build's record): never sent, completed (owner decision
            # 2026-12-22); only while it is still that record (a removal the
            # user makes meanwhile is the user's).
            complete_unsent_removal(cloud_image_id)
            continue
        local_image_id = _safe_int(tombstone.get('local_image_id')) or _retained_image_id(cloud_image_id)
        if local_image_id > 0 and (
            microscope_image_requires_public_spore_anchor(local_image_id)
            or (microscope_image_requires_owner_sync_anchor(local_image_id)
                and _owner_sync_parents_supported(client))
        ):
            # A protected microscope anchor: its removal is cancelled.
            try:
                _cancel_microscope_anchor_tombstones(observation_id, local_image_id, cloud_image_id)
            except Exception as exc:
                warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: could not cancel "
                                f"protected microscope anchor tombstone {cloud_image_id}: {exc}")
                continue
            print(f'[cloud_sync] Cancelled tombstone for microscope image {local_image_id}: '
                  f'public spore metadata anchor required', flush=True)
            continue
        try:
            outcome = send_photo_tombstone(client, tombstone)
            if outcome == TOMBSTONE_SENT:
                sent += 1               # (its queue entry was completed with the acknowledgement)
            elif outcome == TOMBSTONE_MOVED:
                # No longer this removal's: the queue entry goes, so the photo
                # is imported under its new observation, with any review of it
                # left on this observation that nothing here can decide.
                drop_moved_removal(observation_id, cloud_image_id)
            else:
                mark_image_tombstone_synced(cloud_image_id)
        except ChildOpHeld as exc:
            warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: "
                            f"photo removal {cloud_image_id} held: {exc}")
        except WriteNoAnswerError as exc:
            # Unanswered: its record stays and the next sync settles it. The
            # observation's other removals wait too; other observations go on.
            warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: "
                            f"photo removal {cloud_image_id} got no answer; settled by the next sync ({exc})")
            break
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: "
                            f"could not sync cloud image tombstone {cloud_image_id}: {exc}")
    if sent or warnings:
        print(f'[cloud_sync] Image tombstone push complete: soft_deleted={sent}, failed={len(warnings)}',
              flush=True)
    return warnings


def _retained_image_id(cloud_id: str) -> int:
    """The local image still holding ``cloud_id`` (a "delete cloud copy"
    removal keeps it: its queued record names no local image)."""
    conn = get_connection()
    try:
        row = conn.execute('SELECT id FROM images WHERE cloud_id = ? LIMIT 1', (str(cloud_id),)).fetchone()
        conn.commit()
    finally:
        conn.close()
    return int(row[0]) if row else 0


def _bound_account() -> str:
    """The account this database syncs with (``linked_cloud_user_id``, in the
    profile settings where the binding check keeps it)."""
    from database.schema import get_app_settings

    return str((get_app_settings() or {}).get('linked_cloud_user_id') or '').strip()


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
    precondition, expected = _precondition(current, unit)
    op = child_writer.authorize_child(
        observation_id=int(observation_id), cloud_observation_id=obs_cloud_id,
        link_generation=_link_generation(int(observation_id)), kind='photo', unit_key=unit, op='patch',
        authority=AUTOMATIC, account=client.user_id, expected_row_version=expected, sent={'deleted_at': None},
        before={key: current.get(key) for key in current}, precondition=precondition,
    )
    # A zero-row answer is read again (another desktop may have restored it).
    return _deliver(client, op, cloud_id=cloud_id, local_id=None, remote_row=current,
                    baseline_of=photo_baseline_of, previous_baseline=baseline_photos(obs_cloud_id).get(cloud_id))
