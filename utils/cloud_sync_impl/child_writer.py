"""The writer's authorization of one child write (redesign §2, stage S4).

A write of one child row (a photo or a measurement) is authorized here, in
one SQLite IMMEDIATE transaction that checks the binding, the review lock of
the row's unit (V3, ``sync_commit.review_lock``) and the privacy hold (V8,
``disclosure.privacy_hold``), refuses while the row has an
outstanding operation, and persists the operation record (expected
version, sent fields, the cloud row as read, authority) before anything is
sent. Its ticket is minted from that record (``sync_writer.child_op_ticket``);
the commit that acknowledges or abandons it (``sync_commit``) consumes it.

It sits above the disclosure rules whose privacy hold it reads; the ticket
boundary (``sync_writer``) and the committer sit below it.
"""

from __future__ import annotations

from database import observation_sync_state as state
from database.schema import get_connection
from utils.cloud_sync_impl.disclosure import privacy_hold
from utils.cloud_sync_impl.sync_commit import DELETE_INTENT, review_lock
from utils.cloud_sync_impl.sync_writer import (
    _CHILD_OP_RULES,
    ChildOp,
    ChildOpHeld,
    ChildOpOutstanding,
    WriteTicketError,
)


def _binding_now(cursor, observation_id: int) -> tuple[str | None, int] | None:
    row = cursor.execute(
        'SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?', (int(observation_id),),
    ).fetchone()
    if row is None:
        return None
    return (str(row[0] or '').strip() or None), int(row[1] or 0)


def _local_row_still_bound(cursor, kind: str, local_id: int, observation_id: int, unit_key: str, *,
                           require: bool = False) -> bool:
    cloud_id = unit_key.split(':', 1)[1] if ':' in unit_key else ''
    if kind == 'photo':
        row = cursor.execute('SELECT observation_id, cloud_id FROM images WHERE id = ?', (local_id,)).fetchone()
    else:
        row = cursor.execute(
            'SELECT i.observation_id, m.cloud_id FROM spore_measurements m JOIN images i ON i.id = m.image_id '
            'WHERE m.id = ?', (local_id,),
        ).fetchone()
    if row is None:
        # Deleted locally since the read: its tombstone decides the cloud
        # row. A first delivery of a metadata write before it exposes
        # nothing; a redelivery after a restart is not made for it.
        return not require
    # A create's row (``<kind>:local:<id>``) is still unlinked.
    expected = '' if cloud_id.startswith('local:') else cloud_id
    return int(row[0] or 0) == observation_id and str(row[1] or '').strip() == expected


def authorize_child(*, observation_id: int, cloud_observation_id: str, link_generation: int, kind: str,
                    unit_key: str, op: str, authority: str, account: str, expected_row_version: int | None,
                    sent: dict, before: dict, precondition: str = '', sync_key: str | None = None,
                    resend: ChildOp | None = None, local_id: int | None = None) -> ChildOp:
    """Authorize one child write and persist its operation record, in one
    IMMEDIATE transaction; raises :class:`ChildOpHeld` (nothing recorded)
    when the row is locked, held for privacy, or the binding moved, and
    :class:`ChildOpOutstanding` when the row already has an operation.

    ``resend``: the row's own outstanding operation, delivered again with
    the same fields and precondition (its delivery count goes up).
    ``local_id``: the local row the decision was made for; it must still be
    this observation's row of that cloud id (a photo moved to another
    observation takes its reviews with it, so a decision of the old owner
    is stale). ``account``: the signed-in account the write is for; the
    record keeps it, and only that account delivers or settles it."""
    if (kind, op) not in _CHILD_OP_RULES:
        raise WriteTicketError(f'no child operation {kind}.{op}')
    account = str(account or '').strip()
    if not account:
        raise WriteTicketError(f'{unit_key}: a child write names its signed-in account')
    if resend is not None and resend.account != account:
        raise ChildOpHeld(f'{unit_key}: its operation was recorded for another account; not sent',
                          reason='account', units=[unit_key])
    if op == 'create':
        if not str(sync_key or '').strip() or ':local:' not in unit_key:
            raise WriteTicketError(f'{unit_key}: a child create names its unlinked row and sync key')
    elif expected_row_version is None or precondition != f'row_version=eq.{int(expected_row_version)}':
        # D6 option B is required (R1): every write of an existing row is
        # pinned to the version it read.
        raise ChildOpHeld(f'{unit_key}: a child write needs the version it expects',
                          reason='precondition', units=[unit_key])
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        binding = _binding_now(cursor, observation_id)
        if binding is None or binding != (str(cloud_observation_id or '').strip() or None, int(link_generation)):
            conn.rollback()
            raise ChildOpHeld(f'obs {observation_id}: unlinked or relinked since the read; {unit_key} not written',
                              reason='binding')
        if local_id is not None and not _local_row_still_bound(cursor, kind, int(local_id), int(observation_id),
                                                               unit_key, require=resend is not None):
            conn.rollback()
            raise ChildOpHeld(f'obs {observation_id}: {unit_key} moved or was relinked since the read; not written',
                              reason='binding')
        locking = review_lock(cursor, observation_id, [unit_key], authority)
        if locking:
            conn.rollback()
            raise ChildOpHeld(f'obs {observation_id}: {unit_key} is under review ({", ".join(sorted(locking))})',
                              reason='review', units=sorted(locking))
        if authority != DELETE_INTENT:
            held = privacy_hold(cursor, int(observation_id))
            if held:
                conn.rollback()
                raise ChildOpHeld(f'obs {observation_id}: {unit_key} waits for {held}', reason='privacy')
        if op == 'create' and state.kept_only_here(cursor, kind, int(unit_key.rsplit(':', 1)[1])):
            # "Keep only on this device", read in this transaction (a
            # resolution applied while this push ran included).
            conn.rollback()
            raise ChildOpHeld(f'{unit_key}: kept only on this device; not created in the cloud',
                              reason='kept_local', units=[unit_key])
        if op == 'tombstone' and not cursor.execute(
                "SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ? AND delete_synced_at IS NULL "
                "AND intent = 'local'",
                (unit_key.split(':', 1)[1],)).fetchone():
            # The user cancelled the removal (rechecked the photo): no
            # delivery of it, first or again, is authorized any more.
            conn.rollback()
            raise ChildOpHeld(f'{unit_key}: its removal was cancelled here; not sent', reason='cancelled',
                              units=[unit_key])
        if op == 'delete' and state.queued_deletion_of(
                state.queued_measurement_deletions(cursor, int(observation_id)), before) is None:
            conn.rollback()
            raise ChildOpHeld(f'{unit_key}: its deletion is not queued here; not sent', reason='cancelled',
                              units=[unit_key])
        existing = state.load_child_op(cursor, kind, unit_key)
        if resend is not None:
            if existing is None or int(existing['op_id']) != int(resend.op_id):
                conn.rollback()
                raise ChildOpHeld(f'{unit_key}: its operation was settled meanwhile', reason='settled')
            state.set_child_op_state(cursor, resend.op_id, 'sending', delivery_increment=True)
            state.refresh_sync_status(cursor, int(observation_id))
            conn.commit()
            return ChildOp(**{**resend.__dict__, 'delivery': int(existing['delivery'] or 0) + 1})
        if existing is not None:
            conn.rollback()
            raise ChildOpOutstanding(f'{unit_key}: an earlier write is outstanding', reason='outstanding',
                                     units=[unit_key])
        record = {'fields': dict(sent or {}), 'precondition': str(precondition or ''),
                  'local_id': None if local_id is None else int(local_id)}
        op_id = state.insert_child_op(
            cursor, observation_id=int(observation_id), kind=kind, unit_key=unit_key, op=op,
            authority=authority, link_generation=int(link_generation), account=account,
            expected_row_version=expected_row_version, sent=record, before=dict(before or {}),
            sync_key=sync_key, state='authorized' if op == 'create' else 'sending',
        )
        # The row stays pending while its operation is outstanding (a crash
        # before the acknowledgement leaves it for the next sync's settle).
        state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
    finally:
        conn.close()
    return ChildOp(op_id=op_id, observation_id=int(observation_id), kind=kind, unit_key=unit_key, op=op,
                   authority=authority, link_generation=int(link_generation),
                   expected_row_version=expected_row_version, sent=dict(sent or {}), before=dict(before or {}),
                   delivery=1, sync_key=sync_key, precondition=str(precondition or ''),
                   local_id=None if local_id is None else int(local_id), account=account)
