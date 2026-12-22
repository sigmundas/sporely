"""One guarded, transactional commit of a sync result (sync-integrity B2).

Every local commit a sync derives from what it read goes through
``commit_sync_result``: the sync-owned field apply, the baseline row, the
review state, the retirement of the intents it settled and the derived
status, in **one** SQLite transaction. The transaction is conditional on the
row the sync read (``SyncGuard``):

- the local revision (``sync_edit_seq``): a user edit since the read makes
  the result stale. Nothing read-derived is committed; the row is held, so
  the next sync reads it again. Before D3 that can show a spurious conflict
  but never loses an edit (audit §9 B2, D0 §7.0, intent spec §2 "Revision");
- the ``cloud_id`` and the link generation: an unlink or account reset since
  the read refuses everything, holds included, so work for an old binding
  can never come back.

Link installation (``install_link``) is guarded by the link generation, the
row's ``sync_key`` and an expected unlinked state; a concurrent content edit
still lets the link install, and the newer edit then stays pending.

B2 changes no cloud write: these are the local halves of today's push, pull
and resolutions. D3 adds the attempt record and receipts on top.
"""

from __future__ import annotations

import contextvars
import json
import functools
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from database import observation_sync_state as state
from database.schema import get_connection


# The account binding generation a running sync started under (B2). Every
# sync commit made while it is set is refused once an account reset moved it.
_SYNC_BINDING_GENERATION: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "sync_binding_generation", default=None,
)


def sends_reviewed_unit(observation_id: int, attempt: dict) -> bool:
    """Whether an automatic resend of ``attempt`` would send a reviewed unit."""
    if attempt.get('scope') == 'visibility_only':
        return False
    conn = get_connection()
    try:
        return _sends_reviewed_unit(conn.cursor(), int(observation_id), attempt)
    finally:
        conn.close()


def within_sync_binding(function):
    """Run a sync entry point under the binding generation current at its
    start (the outermost entry point decides; nested ones reuse it)."""
    @functools.wraps(function)
    def wrapper(*args, **kwargs):
        if _SYNC_BINDING_GENERATION.get() is not None:
            return function(*args, **kwargs)
        conn = get_connection()
        try:
            generation = state.binding_generation(conn.cursor())
            conn.commit()
        except sqlite3.OperationalError:
            generation = None
        finally:
            conn.close()
        token = _SYNC_BINDING_GENERATION.set(generation)
        try:
            return function(*args, **kwargs)
        finally:
            _SYNC_BINDING_GENERATION.reset(token)
    return wrapper


@dataclass(frozen=True)
class SyncGuard:
    """What a sync read of one local observation saw."""

    observation_id: int
    edit_seq: int
    cloud_id: str | None
    link_generation: int
    child_pending: int | None = None    # the child-pending count read (None: unknown)


class _Unset:
    def __repr__(self) -> str:
        return "UNSET"


UNSET = _Unset()


def _guard_values(row) -> tuple[int, str | None, int]:
    cloud_id = str(row["cloud_id"] or "").strip() or None
    return int(row["sync_edit_seq"] or 0), cloud_id, int(row["sync_link_generation"] or 0)


def guard_from_row(row: dict | sqlite3.Row) -> SyncGuard:
    """The guard of a local row the caller already read (``SELECT *``).

    A row without the state columns (a partial read) is guarded by the row
    as it is now, which is never newer than the caller's read.
    """
    data = dict(row)
    if "sync_edit_seq" not in data or "sync_link_generation" not in data:
        current = read_guard(int(data["id"]))
        if current is not None:
            return current
        cloud_id = str(data.get("cloud_id") or "").strip() or None
        return SyncGuard(int(data["id"]), 0, cloud_id, 0)
    edit_seq, cloud_id, generation = _guard_values(data)
    child_pending = data.get("sync_child_pending")
    return SyncGuard(
        int(data["id"]), edit_seq, cloud_id, generation,
        int(child_pending) if child_pending is not None else None,
    )


def read_guard(observation_id: int) -> SyncGuard | None:
    """The guard of a local row as it is now: for a sync step that reads it."""
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        row = _read_state_row(conn.cursor(), int(observation_id))
        conn.commit()
    except sqlite3.OperationalError:
        row = None
    finally:
        conn.close()
    if row is None:
        return None
    edit_seq, cloud_id, generation = _guard_values(row)
    return SyncGuard(
        int(row["id"]), edit_seq, cloud_id, generation, int(row["sync_child_pending"] or 0),
    )


def _read_state_row(cursor, observation_id: int):
    return cursor.execute(
        "SELECT id, cloud_id, sync_status, sync_edit_seq, sync_link_generation, sync_child_pending "
        "FROM observations WHERE id = ?",
        (int(observation_id),),
    ).fetchone()


@dataclass
class CommitResult:
    committed: bool
    reason: str = ""
    applied: object = None
    status: str | None = None       # sync_status after the commit

    def __bool__(self) -> bool:
        return self.committed


def commit_sync_result(
    guard: SyncGuard,
    *,
    apply: Callable[[sqlite3.Cursor], object] | None = None,
    baseline: str | None | _Unset = UNSET,
    settle: bool = False,
    settle_children: bool = False,
    review: set[str] | frozenset[str] | None | _Unset = UNSET,
    review_reasons=None,
    review_unread: bool = False,
    keep_create_marker: bool = False,
    link_requires_read: bool = False,
    hold: bool = False,
    child_pending: bool = False,
    install_cloud_id: str | None = None,
    retry_remote_media: bool = False,
    keep_intent_units: frozenset[str] | set[str] = frozenset(),
    acknowledge_attempt: str | None = None,
    settle_through: int | None = None,
    create_attempt: dict | None = None,
) -> CommitResult:
    """Commit one sync result for ``guard.observation_id``, or nothing.

    - ``apply(cursor)``: the sync-owned local writes (never an intent);
    - ``baseline``: the snapshot to store for the row's link (``None`` or
      ``''`` deletes it);
    - ``settle``: the row's observation state is settled up to the revision
      read: its intents are retired, the hold and errors are cleared and
      ``synced_at`` is stamped;
    - ``settle_children``: the media work it read was sent;
    - ``review``: the units under review afterwards (an empty set ends the
      review: the classification found the sides converged); ``UNSET``
      leaves the review as it is;
    - ``hold`` / ``child_pending``: the row stays pending;
    - ``install_cloud_id``: install this link (see ``install_link``);
    - ``keep_intent_units``: units whose intents a settle keeps (work the
      sync read but did not send or see converge); the row stays pending;
    - ``retry_remote_media``: cloud media is still missing locally; the
      synced time is cleared so the next pull reads the row again and
      retries the download (pull work, never push work);
    - ``acknowledge_attempt``: this commit consumes the row's outstanding
      ``save_observation`` attempt with that mutation id (D3, D0 §7.2), in
      the same transaction; refused when the row holds no such attempt, so
      an attempt is consumed exactly once. ``settle_through`` then names the
      revision the attempt classified: a settle retires only intents up to
      it, so a unit edited since stays pending (unit-by-unit
      acknowledgement, D0 §7.3).
    - ``create_attempt`` (with ``install_cloud_id``): the create's phase-2
      ``save_observation`` attempt, handed over from the create marker
      (D0 §10) in the transaction that installs the link. Installing a link
      always ends the row's create marker.

    **Serialisation (D0 §7.2).** While a row has an outstanding attempt, no
    other commit may store its baseline or settle it: such a commit is
    refused (reason ``attempt``) and the row stays pending until the
    attempt is resolved by its answer, a replay or a settle.

    Returns a falsy result when the guard refused the commit.
    """
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.cursor()
        row = _read_state_row(cursor, int(guard.observation_id))
        if row is None:
            conn.rollback()
            return CommitResult(False, "missing")
        edit_seq, cloud_id, generation = _guard_values(row)
        expected_binding = _SYNC_BINDING_GENERATION.get()
        if expected_binding is not None and state.binding_generation(cursor) != expected_binding:
            # The account was reset after this sync started: nothing of it
            # may land in the new binding.
            conn.rollback()
            return CommitResult(False, "binding")
        if generation != guard.link_generation:
            conn.rollback()
            return CommitResult(False, "link_generation")
        if install_cloud_id is not None:
            if cloud_id not in (None, str(install_cloud_id)) or guard.cloud_id is not None:
                conn.rollback()
                return CommitResult(False, "link")
            cursor.execute(
                "UPDATE observations SET cloud_id = ? WHERE id = ?",
                (str(install_cloud_id), int(guard.observation_id)),
            )
            cloud_id = str(install_cloud_id)
        elif cloud_id != guard.cloud_id:
            conn.rollback()
            return CommitResult(False, "cloud_id")
        obs_id = int(guard.observation_id)
        # No baseline-revision recheck: sync entry points run one at a time
        # (the sync lock, R2c), so no other sync result can be committed
        # between this sync's read and its commit.
        outstanding = state.load_save_attempt(cursor, obs_id)
        if acknowledge_attempt is not None:
            if outstanding is None or str(outstanding.get("mutation_id") or "") != str(acknowledge_attempt):
                conn.rollback()
                return CommitResult(False, "attempt")
        elif outstanding is not None and (not isinstance(baseline, _Unset) or settle or apply is not None):
            # An unresolved save: no other baseline writer advances the row.
            state.hold_for_sync(cursor, obs_id)
            conn.commit()
            return CommitResult(False, "attempt")
        if edit_seq != guard.edit_seq and acknowledge_attempt is not None:
            # The acknowledgement's own pre-read moved: keep the attempt, it
            # is consumed by the next resolution (a replay or settle).
            state.hold_for_sync(cursor, obs_id)
            conn.commit()
            return CommitResult(False, "edit_seq")
        if edit_seq != guard.edit_seq and link_requires_read:
            # A link judged on the read itself (the copies converged under
            # review): a user edit since refuses it; the review stays.
            conn.rollback()
            return CommitResult(False, "edit_seq")
        if edit_seq != guard.edit_seq:
            # A user edit landed after the read: commit only what does not
            # depend on the read (the link, and for a link the judged
            # baseline, which the edit is then a local change against).
            if install_cloud_id is not None and isinstance(baseline, str) and baseline.strip():
                # (The review rule holds here too: a reviewed unit's baseline
                # is not taken from this read.)
                kept = state.review_units(cursor, obs_id)
                text = state.protected_baseline(baseline, state.load_baseline(cursor, cloud_id), kept) \
                    if kept else baseline
                if text is not None:
                    state.write_baseline(cursor, obs_id, cloud_id, text, generation)
            if install_cloud_id is not None:
                if not keep_create_marker:
                    _hand_over_create(cursor, obs_id, cloud_id, generation, create_attempt)
                if not isinstance(review, _Unset) and review:
                    # The link's review never depends on the read.
                    state.record_review(cursor, obs_id, review, reasons=review_reasons, unread=review_unread)
            state.hold_for_sync(cursor, obs_id)
            conn.commit()
            return CommitResult(install_cloud_id is not None, "edit_seq")
        if isinstance(baseline, str) and baseline.strip():
            stored_version = state.baseline_row_version(cursor, obs_id)
            new_version = state.snapshot_row_version(baseline)
            if stored_version is not None and new_version is not None and new_version < stored_version:
                # An older read never moves the acknowledged version back.
                state.hold_for_sync(cursor, obs_id)
                conn.commit()
                return CommitResult(False, "row_version")
        if acknowledge_attempt is not None:
            state.store_save_attempt(cursor, obs_id, None)
        # The review rule: an automatic commit applies nothing to, and keeps
        # the baseline and intents of, a reviewed unit, and ends no review.
        protected = state.review_units(cursor, obs_id)
        applied = apply(cursor) if apply is not None else None
        if not isinstance(baseline, _Unset):
            if cloud_id:
                text = baseline or ""
                if protected and text:
                    text = state.protected_baseline(text, state.load_baseline(cursor, cloud_id), protected)
                if text is not None:
                    state.write_baseline(cursor, obs_id, cloud_id, text, generation)
        if install_cloud_id is not None and not keep_create_marker:
            _hand_over_create(cursor, obs_id, cloud_id, generation, create_attempt)
        if settle and state.WHOLE_ROW_REVIEW in protected:
            settle = False
        if settle:
            kept = sorted({str(unit) for unit in (keep_intent_units or ())} | protected)
            exclusion = (" AND unit NOT IN (" + ",".join("?" for _ in kept) + ")") if kept else ""
            through = int(settle_through) if settle_through is not None else int(guard.edit_seq)
            cursor.execute(
                "DELETE FROM observation_sync_intents WHERE observation_id = ? AND intent_id <= ?" + exclusion,
                (obs_id, through, *kept),
            )
            columns = state._columns(cursor, "observations")
            clears = "".join(f", {name} = NULL" for name in state._ERROR_COLUMNS if name in columns)
            stamp = ", synced_at = ?" if "synced_at" in columns else ""
            cursor.execute(
                "UPDATE observations SET sync_held = 0, "
                "sync_status = CASE WHEN sync_status = 'blocked' THEN 'dirty' ELSE sync_status END"
                f"{clears}{stamp} WHERE id = ?",
                ((datetime.now(timezone.utc).isoformat(),) if stamp else ()) + (obs_id,),
            )
        if settle_children:
            # Only the child work this sync read: a mark made since survives.
            if guard.child_pending is None:
                cursor.execute("UPDATE observations SET sync_child_pending = 0 WHERE id = ?", (obs_id,))
            else:
                cursor.execute(
                    "UPDATE observations SET sync_child_pending = 0 "
                    "WHERE id = ? AND sync_child_pending <= ?",
                    (obs_id, int(guard.child_pending)),
                )
        if retry_remote_media and "synced_at" in state._columns(cursor, "observations"):
            cursor.execute("UPDATE observations SET synced_at = NULL WHERE id = ?", (obs_id,))
        if not isinstance(review, _Unset) and review:
            # (An automatic commit never ends a review: only a resolution's
            # rebase does, ``commit_resolution``.)
            state.record_review(cursor, obs_id, review, reasons=review_reasons, unread=review_unread)
        if hold:
            cursor.execute("UPDATE observations SET sync_held = 1 WHERE id = ?", (obs_id,))
        if child_pending:
            cursor.execute(
                "UPDATE observations SET sync_child_pending = sync_child_pending + 1 WHERE id = ?", (obs_id,),
            )
        state.refresh_sync_status(cursor, obs_id)
        status_row = cursor.execute("SELECT sync_status FROM observations WHERE id = ?", (obs_id,)).fetchone()
        conn.commit()
        return CommitResult(True, "", applied, str(status_row[0]) if status_row and status_row[0] else None)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _hand_over_create(cursor, obs_id: int, cloud_id: str, generation: int, attempt: dict | None) -> None:
    """End the create marker; store its phase-2 attempt, if any (D0 §10)."""
    state.delete_create_marker(cursor, obs_id)
    if attempt is None:
        return
    record = dict(attempt)
    if not state.store_save_attempt(cursor, obs_id, record):
        state.create_attempt_carrier(cursor, obs_id, cloud_id, generation, record)


def install_link(
    observation_id: int,
    cloud_id: str,
    *,
    link_generation: int,
    sync_key: str | None,
    edit_seq: int,
    baseline: str | None = None,
    settle: bool = False,
    hold: bool = True,
    settle_through: int | None = None,
    create_attempt: dict | None = None,
    review=UNSET,
    review_reasons=None,
    review_unread: bool = False,
    keep_create_marker: bool = False,
    link_requires_read: bool = False,
) -> CommitResult:
    """Install the link a POST or an adoption produced, guarded.

    Refused when the row was unlinked or reset since the sync read it (link
    generation), is linked to another row, or no longer has the ``sync_key``
    the cloud row was created with. ``baseline`` is the judged remote row's
    snapshot: link and baseline commit together (S6). By default the row
    stays held until the push's final commit settles it. ``settle_through``
    limits a settle to the intents up to that revision (the create marker's:
    a later edit stays pending); ``create_attempt`` hands the create's
    phase-2 attempt over with the link (``commit_sync_result``).
    """
    if sync_key is not None:
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT sync_key FROM observations WHERE id = ?", (int(observation_id),),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return CommitResult(False, "missing")
        if str(row["sync_key"] or "") != str(sync_key):
            return CommitResult(False, "sync_key")
    guard = SyncGuard(int(observation_id), int(edit_seq), None, int(link_generation))
    return commit_sync_result(
        guard,
        install_cloud_id=str(cloud_id),
        baseline=baseline if baseline is not None else UNSET,
        settle=settle,
        hold=hold and not settle,
        settle_through=settle_through,
        create_attempt=create_attempt,
        review=review,
        review_reasons=review_reasons,
        review_unread=review_unread,
        keep_create_marker=keep_create_marker,
        link_requires_read=link_requires_read,
    )


# ── save_observation attempts (D3, D0 §7.2) ─────────────────────────────────

def _sends_reviewed_unit(cursor, obs_id: int, attempt: dict, only=None) -> bool:
    reviews = set(state.review_units(cursor, int(obs_id))) if only is None else set(only)
    if not reviews:
        return False
    sent = {str(unit) for unit in attempt.get('sent_units') or ()}
    changes = dict((attempt.get('request') or {}).get('changes') or {})
    if (attempt.get('request') or {}).get('identity') is not None:
        # The server replaces the assessment and derives the guess with it.
        sent |= {'identity', 'assessment', 'species_guess'}
    location = (attempt.get('request') or {}).get('location')
    if location is not None:
        # A point move clears the country and region on the server.
        sent |= {'point', 'geography'} if location.get('op') == 'set_point' else {'geography'}
    return state.WHOLE_ROW_REVIEW in reviews and bool(sent or changes) or bool(sent & reviews) or any(
        state.review_protects(reviews, column) for column in changes)


def record_save_attempt(guard: SyncGuard, attempt: dict, *,
                        refuse: Callable[[sqlite3.Cursor], str] | None = None) -> CommitResult:
    """Persist an attempt before it is dispatched, in its own commit.

    Refused (nothing recorded, the row held) when the row moved since the
    classification read it: a user edit, an unlink or reset, or an attempt
    already outstanding (one save per observation,
    D0 decision b); or when ``refuse(cursor)`` names a reason in this
    transaction (V8: a widening that must wait). The request is then never sent; the row is classified
    again (intent spec §3.3).
    """
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.cursor()
        row = _read_state_row(cursor, int(guard.observation_id))
        if row is None:
            conn.rollback()
            return CommitResult(False, "missing")
        edit_seq, cloud_id, generation = _guard_values(row)
        obs_id = int(guard.observation_id)
        expected_binding = _SYNC_BINDING_GENERATION.get()
        reason = ""
        if expected_binding is not None and state.binding_generation(cursor) != expected_binding:
            reason = "binding"
        elif generation != guard.link_generation:
            reason = "link_generation"
        elif cloud_id != guard.cloud_id:
            reason = "cloud_id"
        elif state.load_save_attempt(cursor, obs_id) is not None:
            reason = "attempt"
        elif edit_seq != guard.edit_seq:
            reason = "edit_seq"
        elif attempt.get('scope') != 'visibility_only' and _sends_reviewed_unit(cursor, obs_id, attempt):
            # The review rule: no automatic save sends a reviewed unit (the
            # privacy narrowing, a save of its own scope, is the exception).
            reason = "review"
        elif refuse is not None:
            reason = refuse(cursor)
        if reason:
            if reason not in {"binding", "link_generation", "cloud_id"}:
                state.hold_for_sync(cursor, obs_id)
                conn.commit()
            else:
                conn.rollback()
            return CommitResult(False, reason)
        if not state.store_save_attempt(cursor, obs_id, attempt):
            # A linked row without a stored baseline: an empty baseline row
            # carries the attempt (an empty snapshot is still "no baseline").
            state.create_attempt_carrier(cursor, obs_id, cloud_id, generation, attempt)
        state.refresh_sync_status(cursor, obs_id)
        conn.commit()
        return CommitResult(True)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def update_save_attempt(observation_id: int, mutation_id: str, **changes) -> bool:
    """Update fields of the outstanding attempt with ``mutation_id`` (its
    delivery count, state, next-eligible time). ``False`` when it is gone."""
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.cursor()
        attempt = state.load_save_attempt(cursor, int(observation_id))
        if attempt is None or str(attempt.get("mutation_id") or "") != str(mutation_id):
            conn.rollback()
            return False
        attempt.update(changes)
        state.store_save_attempt(cursor, int(observation_id), attempt)
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def discard_save_attempt(observation_id: int, mutation_id: str, *, hold: bool = True,
                         review: set[str] | frozenset[str] | None = None, review_reasons=None,
                         only_if_unsent: bool = False, review_unread: bool = False) -> bool:
    """End an attempt that never applied (``abandoned``, ``conflict``, an
    input error): the row is held, so it is classified again from its base,
    and optionally ``review`` units are opened in the same transaction."""
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.cursor()
        attempt = state.load_save_attempt(cursor, int(observation_id))
        if attempt is None or str(attempt.get("mutation_id") or "") != str(mutation_id):
            conn.rollback()
            return False
        if only_if_unsent and (int(attempt.get("deliveries") or 0) != 0 or attempt.get("state") != "waiting"):
            # Handed to the transport meanwhile: its id must be settled, never dropped.
            conn.rollback()
            return False
        state.store_save_attempt(cursor, int(observation_id), None)
        if review:
            # ``review_unread``: the cloud value cannot be told apart from the
            # base (changed and changed back): no automatic send decides it,
            # the user does (a read review turned unread gets a new id).
            state.record_review(cursor, int(observation_id), review, reasons=review_reasons,
                                unread=bool(review_unread))
        if hold:
            state.hold_for_sync(cursor, int(observation_id))
        state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ── The review lock (redesign §2 V3, stage S4) ───────────────────────────────

AUTOMATIC = 'automatic'
DELETE_INTENT = 'delete_intent'

#: Child unit prefix -> the collective review unit that locks it. A
#: collective ``images`` review keeps holding the measurements too (S3,
#: conservative).
_COLLECTIVE_LOCKS = {
    'photo': frozenset({'*', 'images'}),
    'measurement': frozenset({'*', 'images', 'measurements'}),
}

def _unit_kind(unit_key: str) -> str:
    return str(unit_key).split(':', 1)[0]


def review_locks(stored: str, unit: str) -> bool:
    """Whether the open review ``stored`` holds the child row ``unit``: its
    own, or a collective one of its kind (the writers' rule and the
    dialog's)."""
    return stored == unit or stored in _COLLECTIVE_LOCKS.get(_unit_kind(unit), frozenset({'*'}))


def review_lock(cursor, observation_id: int, unit_keys, authority: str) -> set[str]:
    """The open reviews that lock any of ``unit_keys`` against ``authority``
    (V3), read on the caller's transaction. A per-row review locks its row;
    ``*`` locks every unit; a collective child review locks every child of
    its kind. A ``DeleteIntent`` (an account-bound tombstone of a deleted
    observation) is locked by nothing.
    A resolution writes nothing to the cloud (R4: it rebases locally,
    ``commit_resolution``), so every writer here is locked alike."""
    if authority == DELETE_INTENT:
        return set()
    reviews = state.review_ids(cursor, int(observation_id))
    if not reviews:
        return set()
    return {stored for unit in unit_keys or () for stored in reviews if review_locks(stored, str(unit))}


# ── Child operations (redesign §2, stage S4) ─────────────────────────────────

def acknowledge_child_op(op, *, baseline: dict | None, row_version: int | None, cloud_id: str,
                         local_id: int | None, apply: Callable[[sqlite3.Cursor], object] | None = None,
                         link: bool = False, seen_file: dict | None = None) -> CommitResult:
    """Commit the acknowledgement of one child operation ``op``
    (``sync_writer.ChildOp``), or nothing: the operation record must still
    be outstanding and the binding it was authorized under unchanged. The
    record is consumed; ``apply`` (the local half) runs and the row's
    baseline becomes ``baseline`` at ``row_version`` only while no review
    that locks the row opened since the authorization (V3: an operation
    authorized before a review may complete, but its acknowledgement neither
    baselines the reviewed row nor ends that review). ``link``: a
    landed create installs the local row's link to ``cloud_id`` in this
    same commit (when the row is still the unlinked one it was authorized
    for), and its baseline only while neither the local nor the cloud unit
    is reviewed."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        record = state.load_child_op(cursor, op.kind, op.unit_key)
        if record is None or int(record['op_id']) != int(op.op_id):
            conn.rollback()
            return CommitResult(False, 'operation_settled')
        state.delete_child_op(cursor, op.op_id)
        removal_cancelled = False
        if op.op == 'tombstone' and state._table_exists(cursor, 'image_tombstones'):
            # The queued removal is complete in the same commit that consumes
            # its record (a crash in between cannot leave it to be sent again
            # over a later restore). No queued record at all: the user
            # cancelled it while it was in flight, so it is reviewed.
            removal_cancelled = cursor.execute('SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ?',
                                               (str(cloud_id),)).fetchone() is None
            cursor.execute('UPDATE image_tombstones SET delete_synced_at = COALESCE(delete_synced_at, ?) '
                           'WHERE deleted_cloud_id = ?', (datetime.now(timezone.utc).isoformat(), str(cloud_id)))
        if op.op == 'delete':
            # The deletion is done in the commit that consumes its record: its
            # queue entry and the row's baseline go with it.
            queued = state.queued_deletion_of(state.queued_measurement_deletions(cursor, op.observation_id), op.before)
            if queued is not None:
                state.end_measurement_deletion(cursor, queued['id'])
            cursor.execute("DELETE FROM child_sync_baselines WHERE kind = 'measurement' AND cloud_id = ?",
                           (str(cloud_id),))
        row = cursor.execute(
            'SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?', (int(op.observation_id),),
        ).fetchone()
        bound = row is not None and int(row[1] or 0) == int(op.link_generation)
        unit_keys = [op.unit_key]
        if link and bound and str(cloud_id or '').strip():
            linked = _install_created_link(cursor, op, str(cloud_id).strip())
            if linked and seen_file is not None:
                # The cloud's object is another file than this device's, by
                # its own change: this one is recorded as seen, never sent
                # (the photo's upload is done, so its later edits are sent).
                cursor.execute('UPDATE images SET synced_at = ? WHERE id = ?',
                               (datetime.now(timezone.utc).isoformat(), int(op.local_id)))
                state.store_photo_media_entry(cursor, op.observation_id, int(op.local_id), {
                    'image': {'id': int(op.local_id), 'filepath': dict(seen_file)}, 'measurements': []})
            if not linked and state.queued_deletion_of(
                    state.queued_measurement_deletions(cursor, op.observation_id), {'sync_key': op.sync_key}) is None:
                # Deleted, moved or linked meanwhile: no baseline of it (a
                # measurement deleted here keeps what was sent: what its
                # queued deletion is checked against).
                baseline = None
            unit_keys.append(f'{op.kind}:{str(cloud_id).strip()}')
        locked = review_lock(cursor, op.observation_id, unit_keys, op.authority)
        applied = None
        if bound and not locked:
            if apply is not None:
                applied = apply(cursor)
            if baseline is not None and str(cloud_id or '').strip():
                state.write_child_baseline(
                    cursor, kind=op.kind, cloud_id=str(cloud_id).strip(), observation_id=op.observation_id,
                    link_generation=op.link_generation, local_id=local_id, row_version=row_version,
                    snapshot=baseline,
                )
        if bound and removal_cancelled:
            state.record_review(cursor, op.observation_id, [op.unit_key], reasons=['removal_landed_after_cancel'])
        state.refresh_sync_status(cursor, op.observation_id)
        conn.commit()
        return CommitResult(bool(bound), '' if bound else 'binding_changed', applied)
    finally:
        conn.close()


def _install_created_link(cursor, op, cloud_id: str) -> bool:
    """The link of a landed create, in its acknowledging commit: only onto
    the row it was authorized for, still unlinked under that observation
    with its key (the rekey trigger moves its local-key review)."""
    if not _create_row_still_live(cursor, op):
        return False
    table = 'images' if op.kind == 'photo' else 'spore_measurements'
    cursor.execute(f'UPDATE {table} SET cloud_id = ? WHERE id = ?', (cloud_id, int(op.local_id)))
    columns = {row[1] for row in cursor.execute(f'PRAGMA table_info({table})').fetchall()}
    if 'legacy_recovery_pending' in columns:
        cursor.execute(f'UPDATE {table} SET legacy_recovery_pending = 0 WHERE id = ?', (int(op.local_id),))
    if op.kind == 'photo':
        # A receipt from before the photo had a cloud row never vouches for
        # that row's object.
        state.forget_photo_media_signatures(cursor, image_ids=[int(op.local_id)])
    return True


def commit_child_link(*, kind: str, local_id: int, observation_id: int, link_generation: int, cloud_id: str,
                      baseline: dict | None, row_version: int | None) -> CommitResult:
    """Link a local child row to its own cloud copy found without a write
    (a one-time legacy recovery): only onto the row still unlinked under
    that observation and link; its baseline only while neither the local
    nor the cloud unit is reviewed."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        binding = cursor.execute('SELECT sync_link_generation FROM observations WHERE id = ?',
                                 (int(observation_id),)).fetchone()
        table = 'images' if kind == 'photo' else 'spore_measurements'
        if kind == 'photo':
            local = cursor.execute('SELECT observation_id, cloud_id FROM images WHERE id = ?',
                                   (int(local_id),)).fetchone()
        else:
            local = cursor.execute('SELECT i.observation_id, m.cloud_id FROM spore_measurements m '
                                   'JOIN images i ON i.id = m.image_id WHERE m.id = ?', (int(local_id),)).fetchone()
        if binding is None or int(binding[0] or 0) != int(link_generation) or local is None \
                or int(local[0] or 0) != int(observation_id) or str(local[1] or '').strip():
            conn.rollback()
            return CommitResult(False, 'binding_changed')
        cursor.execute(f'UPDATE {table} SET cloud_id = ? WHERE id = ?', (str(cloud_id), int(local_id)))
        columns = {row[1] for row in cursor.execute(f'PRAGMA table_info({table})').fetchall()}
        if 'legacy_recovery_pending' in columns:
            cursor.execute(f'UPDATE {table} SET legacy_recovery_pending = 0 WHERE id = ?', (int(local_id),))
        units = [f'{kind}:local:{int(local_id)}', f'{kind}:{cloud_id}']
        if baseline is not None and not review_lock(cursor, int(observation_id), units, AUTOMATIC):
            state.write_child_baseline(cursor, kind=kind, cloud_id=str(cloud_id), observation_id=int(observation_id),
                                       link_generation=int(link_generation), local_id=int(local_id),
                                       row_version=row_version, snapshot=baseline)
        state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
        return CommitResult(True)
    finally:
        conn.close()


def drop_moved_removal(observation_id: int, cloud_id: str) -> None:
    """One commit: the queued removal of a photo the cloud moved to another
    observation ends, and so does a review of that photo stranded on this
    observation (no local row of it here, and the cloud observation no longer
    holds it: no dialog could ever show it to decide)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        cursor.execute('DELETE FROM image_tombstones WHERE deleted_cloud_id = ?', (str(cloud_id),))
        held_here = cursor.execute('SELECT 1 FROM images WHERE observation_id = ? AND cloud_id = ?',
                                   (int(observation_id), str(cloud_id))).fetchone()
        if not held_here and int(observation_id or 0) > 0:
            cursor.execute('DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?',
                           (int(observation_id), state.photo_unit(cloud_id)))
            # Nor its baseline here: the photo is another observation's now
            # (otherwise its absence would read as a cloud removal).
            cursor.execute("DELETE FROM child_sync_baselines WHERE kind = 'photo' AND cloud_id = ? "
                           "AND observation_id = ?", (str(cloud_id), int(observation_id)))
            state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
    finally:
        conn.close()


def complete_unsent_removal(cloud_id: str) -> None:
    """End a pending removal that is not the user's own (never sent): its
    record goes when a local photo still holds the cloud row (the photo
    stays in the cloud and reads as uploaded), else it is completed. A
    record the user's own removal made ``local`` meanwhile is left alone."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        pending = "deleted_cloud_id = ? AND delete_synced_at IS NULL AND intent <> 'local'"
        conn.execute(f'DELETE FROM image_tombstones WHERE {pending} AND deleted_cloud_id IN '
                     f'(SELECT cloud_id FROM images WHERE cloud_id IS NOT NULL)', (str(cloud_id),))
        conn.execute(f'UPDATE image_tombstones SET delete_synced_at = COALESCE(deleted_at, ?) WHERE {pending}',
                     (datetime.now(timezone.utc).isoformat(), str(cloud_id)))
        conn.commit()
    finally:
        conn.close()


def end_child_review(observation_id: int, unit: str) -> None:
    """End one row's own review (its question is asked again if it returns)."""
    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute('DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?',
                       (int(observation_id), str(unit)))
        state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
    finally:
        conn.close()


def forget_served_outputs(observation_id: int) -> None:
    conn = get_connection()
    try:
        state.forget_job_outputs(conn.cursor(), int(observation_id))
        conn.commit()
    finally:
        conn.close()


def end_absent_child_reviews(observation_id: int, photo_ids: set[str], measurement_ids: set[str]) -> None:
    """End the per-row reviews of cloud photos and measurements that neither
    the cloud observation (its complete read) nor this device's observation
    holds any more: nothing is left to decide, and no dialog shows them. A
    measurement with a queued deletion is ``end_absent_deletion``'s."""
    observation_id = int(observation_id)
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        queued = {entry['cloud_id'] for entry in state.queued_measurement_deletions(cursor, observation_id)}
        for unit in state.review_ids(cursor, observation_id):
            kind, _, cloud_id = unit.partition(':')
            if kind == 'photo':
                present, sql = photo_ids, 'SELECT 1 FROM images WHERE observation_id = ? AND cloud_id = ?'
            elif kind == 'measurement':
                present, sql = measurement_ids | queued, (
                    'SELECT 1 FROM spore_measurements m JOIN images i ON i.id = m.image_id '
                    'WHERE i.observation_id = ? AND m.cloud_id = ?')
            else:
                continue
            if not cloud_id or cloud_id.startswith('local:') or cloud_id in present \
                    or cursor.execute(sql, (observation_id, cloud_id)).fetchone():
                continue
            cursor.execute('DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?',
                           (observation_id, unit))
            state.refresh_sync_status(cursor, observation_id)
        conn.commit()
    finally:
        conn.close()


def end_absent_deletion(observation_id: int, deletion: dict, photo_ids: set[str]) -> bool:
    """End a queued measurement deletion whose row the cloud observation no
    longer holds (``photo_ids``: its photos), with the row's baseline and
    review: it is gone on both sides. ``False``, nothing changed, while the
    row's create is unanswered, or its photo was moved in the cloud and the
    copy here is undecided (the deletion goes where the photo goes)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        waiting = any(op and op['op'] == 'create' and op['sync_key'] == deletion['sync_key']
                      for op in state.observation_child_ops(cursor, int(observation_id)))
        photo = deletion['image_cloud_id']
        if waiting or (photo not in photo_ids and cursor.execute(
                'SELECT 1 FROM images WHERE observation_id = ? AND cloud_id = ? '
                'UNION SELECT 1 FROM observation_sync_reviews WHERE unit = ?',
                (int(observation_id), photo, state.photo_unit(photo))).fetchone()):
            conn.rollback()
            return False
        state.end_measurement_deletion(cursor, deletion['id'])
        if deletion['cloud_id']:
            cursor.execute("DELETE FROM child_sync_baselines WHERE kind = 'measurement' AND cloud_id = ?",
                           (deletion['cloud_id'],))
            cursor.execute('DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?',
                           (int(observation_id), state.measurement_unit(deletion['cloud_id'])))
        state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
        return True
    finally:
        conn.close()


def abandon_child_op(op, *, review_reasons=None, expect_delivery=None, expect_sent_at=None) -> CommitResult:
    """End child operation ``op`` without an acknowledgement (a definite
    refusal, or a lost answer the evidence settles against it). With
    ``review_reasons`` the row is put under review in the same transaction
    (its own unit: the next sync never sends around it). ``expect_delivery``
    / ``expect_sent_at``: the evidence was read at that delivery; a delivery
    made since refuses the abandonment."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        record = state.load_child_op(cursor, op.kind, op.unit_key)
        if record is None or int(record['op_id']) != int(op.op_id) or (
                expect_delivery is not None and int(record['delivery'] or 0) != int(expect_delivery)) or (
                expect_sent_at is not None and record.get('sent_at') != expect_sent_at):
            conn.rollback()
            return CommitResult(False, 'operation_settled')
        state.delete_child_op(cursor, op.op_id)
        row = cursor.execute(
            'SELECT sync_link_generation FROM observations WHERE id = ?', (int(op.observation_id),),
        ).fetchone()
        if review_reasons and row is not None and int(row[0] or 0) == int(op.link_generation):
            state.record_review(cursor, op.observation_id, [op.unit_key], reasons=list(review_reasons))
        state.refresh_sync_status(cursor, op.observation_id)
        conn.commit()
        return CommitResult(True)
    finally:
        conn.close()


def mark_child_op_sending(op) -> bool:
    """A create about to be sent (its one request follows this commit): the
    record turns ``sending``. ``False`` when it was settled meanwhile."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        record = state.load_child_op(cursor, op.kind, op.unit_key)
        if record is None or int(record['op_id']) != int(op.op_id) or record['state'] != 'authorized':
            conn.rollback()
            return False
        if not _create_row_still_live(cursor, op):
            # Deleted, linked, moved or relinked since the authorization: the
            # create is not sent (it never was) and its record ends.
            state.delete_child_op(cursor, op.op_id)
            state.refresh_sync_status(cursor, int(op.observation_id))
            conn.commit()
            return False
        state.set_child_op_state(cursor, op.op_id, 'sending')
        conn.commit()
        return True
    finally:
        conn.close()


def _create_row_still_live(cursor, op) -> bool:
    """The create's local row still exists, unlinked, with its key, under
    the observation and link generation it was authorized for."""
    local_id = op.local_id
    if not local_id:
        return False
    if op.kind == 'photo':
        row = cursor.execute('SELECT observation_id, cloud_id, sync_key FROM images WHERE id = ?',
                             (int(local_id),)).fetchone()
    else:
        row = cursor.execute(
            'SELECT i.observation_id, m.cloud_id, m.sync_key FROM spore_measurements m '
            'JOIN images i ON i.id = m.image_id WHERE m.id = ?', (int(local_id),)).fetchone()
    binding = cursor.execute('SELECT sync_link_generation FROM observations WHERE id = ?',
                             (int(op.observation_id),)).fetchone()
    return bool(
        row is not None and binding is not None
        and int(row[0] or 0) == int(op.observation_id) and not str(row[1] or '').strip()
        and str(row[2] or '').strip() == str(op.sync_key or '').strip()
        and int(binding[0] or 0) == int(op.link_generation)
    )


def hold_child_op_uncertain(op) -> bool:
    """A lost answer the evidence cannot settle (a write of unversioned
    columns only, over a row that shows the old values: it may have landed
    and been reverted): the record stays, ``uncertain``; nothing resends it
    and the row is reported."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        changed = state.set_child_op_state(conn.cursor(), op.op_id, 'uncertain')
        conn.commit()
        return changed
    finally:
        conn.close()


def record_child_review(observation_id: int, unit_keys, *, reasons) -> None:
    """Open a review of these child rows (each its own unit)."""
    keys = sorted({str(unit) for unit in (unit_keys or ()) if state.is_child_unit(unit)})
    if not keys:
        return
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), int(observation_id), keys, reasons=list(reasons or ()))
        conn.commit()
    finally:
        conn.close()


def commit_child_apply(*, observation_id: int, cloud_observation_id: str, link_generation: int, kind: str,
                       unit_key: str, cloud_id: str, local_id: int | None, row_version: int | None,
                       baseline: dict, apply: Callable[[sqlite3.Cursor], object] | None,
                       authority: str = 'automatic', edit_seq: int | None = None,
                       expected_baseline=UNSET) -> CommitResult:
    """Commit a cloud value of one child row into its local row and its
    baseline (a one-sided cloud change: no cloud write), or nothing: the
    binding must be the one read, the local row must not have been edited
    since the decision was read (``edit_seq``, the observation's local
    revision, which a child edit moves) and must still be this
    observation's row of that cloud id, the row's baseline must still be
    ``expected_baseline`` (the one the decision was read against, ``None``
    for none; a later commit of the row wins), no review may lock the row,
    and the row may have no outstanding operation (its own write decides
    first)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        row = cursor.execute(
            'SELECT cloud_id, sync_link_generation, sync_edit_seq FROM observations WHERE id = ?',
            (int(observation_id),),
        ).fetchone()
        if row is None or (str(row[0] or '').strip() != str(cloud_observation_id or '').strip()) \
                or int(row[1] or 0) != int(link_generation):
            conn.rollback()
            return CommitResult(False, 'binding_changed')
        if edit_seq is not None and int(row[2] or 0) != int(edit_seq):
            conn.rollback()
            return CommitResult(False, 'edit_seq')
        if local_id is not None:
            if kind == 'photo':
                local = cursor.execute('SELECT observation_id, cloud_id FROM images WHERE id = ?',
                                       (int(local_id),)).fetchone()
            else:
                local = cursor.execute(
                    'SELECT i.observation_id, m.cloud_id FROM spore_measurements m '
                    'JOIN images i ON i.id = m.image_id WHERE m.id = ?', (int(local_id),)).fetchone()
            if local is None or int(local[0] or 0) != int(observation_id) \
                    or str(local[1] or '').strip() != str(cloud_id):
                conn.rollback()
                return CommitResult(False, 'binding_changed')
        if review_lock(cursor, observation_id, [unit_key], authority):
            conn.rollback()
            return CommitResult(False, 'reviewed')
        current = state.child_baseline_row(cursor, observation_id, kind, str(cloud_id))
        if isinstance(row_version, int) and current is not None and isinstance(current[1], int) \
                and current[1] > row_version:
            # An older read than the one already acknowledged (another pass
            # committed a newer version meanwhile): never rolled back.
            conn.rollback()
            return CommitResult(False, 'older_read')
        if expected_baseline is not UNSET:
            if (current[0] if current is not None else None) != (
                    dict(expected_baseline) if expected_baseline is not None else None):
                conn.rollback()
                return CommitResult(False, 'baseline_moved')
        if state.load_child_op(cursor, kind, unit_key) is not None:
            conn.rollback()
            return CommitResult(False, 'operation_outstanding')
        applied = apply(cursor) if apply is not None else None
        if applied is False:
            # The apply found its own precondition gone (in this transaction).
            conn.rollback()
            return CommitResult(False, 'apply_refused')
        if local_id is None and isinstance(applied, int) and not isinstance(applied, bool):
            local_id = applied              # an insert-local: the row it inserted
        state.write_child_baseline(
            cursor, kind=kind, cloud_id=str(cloud_id), observation_id=int(observation_id),
            link_generation=int(link_generation), local_id=local_id, row_version=row_version, snapshot=baseline,
        )
        state.refresh_sync_status(cursor, int(observation_id))
        conn.commit()
        return CommitResult(True, '', applied)
    finally:
        conn.close()


# ── A resolution's rebase (redesign §11.4, stage R4) ─────────────────────────

def _insert_downloaded_child(cursor, observation_id: int, child, inserted: dict) -> int | None:
    """Insert the local row of a cloud row a resolution downloads (in the
    Apply's transaction). ``None`` refuses the Apply: the cloud row, or its
    key, is already held here, or a measurement's photo is not this
    observation's."""
    table = 'images' if child.kind == 'photo' else 'spore_measurements'
    columns = state._columns(cursor, table)
    values = dict(child.insert or {})
    if cursor.execute(f'SELECT 1 FROM {table} WHERE cloud_id = ? LIMIT 1', (str(child.cloud_id),)).fetchone():
        return None
    key = str(values.get('sync_key') or '').strip()
    if key and 'sync_key' in columns and cursor.execute(
            f'SELECT 1 FROM {table} WHERE sync_key = ? LIMIT 1', (key,)).fetchone():
        return None
    now = datetime.now(timezone.utc).isoformat()
    if child.kind == 'photo':
        values.update({'observation_id': int(observation_id), 'source_role': 'cloud_recovery_cache',
                       'file_purpose': 'cache', 'created_at': now})
    else:
        parent = inserted.get(('photo', str(child.parent_cloud_id))) if child.parent_cloud_id \
            else int(values.get('image_id') or 0)
        if not parent or not cursor.execute('SELECT 1 FROM images WHERE id = ? AND observation_id = ?',
                                            (int(parent), int(observation_id))).fetchone():
            return None
        values['image_id'] = int(parent)
    values.update({'cloud_id': str(child.cloud_id), 'synced_at': now})
    row = {name: value for name, value in values.items() if name in columns}
    cursor.execute(f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join('?' for _ in row)})",
                   list(row.values()))
    local_id = int(cursor.lastrowid)
    return local_id


def _photo_ops_outstanding(cursor, image_id: int) -> bool:
    """Whether a cloud write of the photo or of one of its measurements is
    outstanding."""
    units = [('photo', row) for row in cursor.execute('SELECT id, cloud_id FROM images WHERE id = ?', (image_id,))]
    units += [('measurement', row) for row in cursor.execute(
        'SELECT id, cloud_id FROM spore_measurements WHERE image_id = ?', (image_id,))]
    return any(
        state.load_child_op(cursor, kind, f'{kind}:{key}') is not None
        for kind, (local_id, cloud_id) in units for key in (f'local:{local_id}', str(cloud_id or '').strip()) if key)


def _move_photo_here(cursor, observation_id: int, child, generation: int) -> bool:
    """Move this device's copy of a photo to the observation the cloud moved
    it to, linked to that cloud row, with what is recorded about it and its
    measurements: their baselines, media receipt, reviews (triggers) and
    queued deletions. The photo's own review is answered by the move; the
    observation it leaves gets a new revision and its statistics text."""
    from database.models import MeasurementDB

    source, cloud_id, image_id = int(child.move_from), str(child.cloud_id), int(child.local_id)
    if cursor.execute("SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ? AND intent = 'local'",
                      (cloud_id,)).fetchone():
        return False                # its removal was queued since
    cursor.execute(
        "UPDATE images SET observation_id = ?, cloud_id = ?, "
        "sort_order = (SELECT COALESCE(MAX(sort_order), -1) + 1 FROM images WHERE observation_id = ?) "
        "WHERE id = ? AND observation_id = ? "
        "AND (cloud_id = ? OR (TRIM(COALESCE(cloud_id, '')) = '' AND sync_key = ?))",
        (observation_id, cloud_id, observation_id, image_id, source, cloud_id, child.sync_key))
    if cursor.rowcount != 1:
        return False
    cursor.execute('DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?',
                   (observation_id, state.photo_unit(cloud_id)))
    cursor.execute(
        "UPDATE child_sync_baselines SET observation_id = ?, link_generation = ? "
        "WHERE (kind = 'photo' AND cloud_id = ?) OR (kind = 'measurement' AND cloud_id IN ("
        "SELECT cloud_id FROM spore_measurements WHERE image_id = ? "
        "UNION SELECT deleted_cloud_id FROM measurement_tombstones WHERE deleted_image_cloud_id = ?))",
        (observation_id, generation, cloud_id, image_id, cloud_id))
    cursor.execute('UPDATE sync_photo_media_signatures SET observation_id = ? WHERE image_id = ?',
                   (observation_id, image_id))
    cursor.execute('UPDATE measurement_tombstones SET observation_id = ? WHERE deleted_image_cloud_id = ?',
                   (observation_id, cloud_id))
    for key, measurement_cloud_id, baseline, version in child.measurement_links:
        cursor.execute("UPDATE spore_measurements SET cloud_id = ? WHERE image_id = ? AND sync_key = ? "
                       "AND TRIM(COALESCE(cloud_id, '')) = ''", (measurement_cloud_id, image_id, key))
        if cursor.rowcount == 1 and baseline is not None:
            state.write_child_baseline(cursor, kind='measurement', cloud_id=measurement_cloud_id,
                                       observation_id=observation_id, link_generation=generation, local_id=None,
                                       row_version=version, snapshot=baseline)
    if state.child_baseline_row(cursor, observation_id, 'photo', cloud_id) is not None:
        child.baseline = None       # its own moved along
    stored = cursor.execute('SELECT spore_statistics FROM observations WHERE id = ?', (source,)).fetchone()[0]
    text = MeasurementDB.shared_spore_statistics_text(cursor, source)
    if stored and stored != text:
        cursor.execute('UPDATE observations SET spore_statistics = ? WHERE id = ?', (text, source))
        state.record_local_unit_edit(cursor, source, ['spore_statistics'])
    state.record_local_child_edit(cursor, source)
    return True


def _marker_state(cursor, observation_id: int):
    """What a resolution compares of the row's create marker: its state and
    when it was frozen (``None`` without one)."""
    marker = state.load_create_marker(cursor, int(observation_id))
    if marker is None:
        return None
    return [str(marker.get('state') or ''), str((marker.get('marker') or {}).get('frozen_at') or '')]


def child_state(cursor, kind: str, local_id: int, observation_id: int) -> str:
    """A fingerprint of one local child row and its child baseline, as a
    comparison read them and as a resolution's commit reads them again (a
    sync-owned write of the row since, which moves no revision, changes
    it)."""
    table = 'images' if kind == 'photo' else 'spore_measurements'
    cursor.execute(f'SELECT * FROM {table} WHERE id = ?', (int(local_id),))
    row = cursor.fetchone()
    columns = [d[0] for d in cursor.description] if cursor.description else []
    local = dict(zip(columns, row)) if row is not None else None
    cloud_id = str((local or {}).get('cloud_id') or '').strip()
    baseline = state.child_baseline_row(cursor, int(observation_id), kind, cloud_id) if cloud_id else None
    return json.dumps([local, baseline[0] if baseline else None, baseline[1] if baseline else None],
                      sort_keys=True, default=str)


def commit_resolution(rebase) -> CommitResult:
    """Commit a resolution's rebase (``resolution.Rebase``) in one
    ``IMMEDIATE`` transaction, or nothing.

    Refused unless the row is still what the comparison showed: its link (or
    an unlinked row keyed to the shown copy), link generation, local
    revision and baseline revision; no save attempt and no child operation
    outstanding on a decided row; and every open review that covers a
    decided unit, or that this Apply ends, is the one shown (its id). Then
    the decided units are rebased onto the shown cloud rows, cloud-side
    values are written locally, intents are recorded or retired, and the
    decided reviews end."""
    obs_id = int(rebase.observation_id)
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        key_column = 'sync_key' if 'sync_key' in state._columns(cursor, 'observations') else 'NULL'
        row = cursor.execute(
            f'SELECT cloud_id, sync_link_generation, sync_edit_seq, {key_column} FROM observations WHERE id = ?',
            (obs_id,),
        ).fetchone()
        if row is None:
            conn.rollback()
            return CommitResult(False, 'missing')
        cloud_id = str(row[0] or '').strip()
        expected_binding = _SYNC_BINDING_GENERATION.get()
        reason = ''
        if expected_binding is not None and state.binding_generation(cursor) != expected_binding:
            reason = 'binding'
        elif int(row[1] or 0) != int(rebase.link_generation):
            reason = 'link_generation'
        elif (cloud_id or None) != (None if rebase.install_link else rebase.cloud_id):
            reason = 'cloud_id'
        elif rebase.install_link and str(row[3] or '').strip() != str(rebase.sync_key or ''):
            reason = 'sync_key'
        elif int(row[2] or 0) != int(rebase.edit_seq):
            reason = 'edited'
        elif not rebase.install_link and state.baseline_revision(cursor, obs_id) != int(rebase.baseline_revision):
            reason = 'baseline_revision'
        elif state.load_save_attempt(cursor, obs_id) is not None:
            reason = 'save_outstanding'
        elif _marker_state(cursor, obs_id) != rebase.shown_marker:
            reason = 'create_marker_changed'
        if not reason:
            for child in rebase.children:
                keys = tuple(child.unit_keys) + tuple(child.guard_keys)
                if any(state.load_child_op(cursor, child.kind, key) is not None for key in keys):
                    reason = 'child_write_outstanding'
                    break
                if child.move_from and _photo_ops_outstanding(cursor, int(child.local_id)):
                    reason = 'child_write_outstanding'
                    break
                if child.local_id and child_state(cursor, child.kind, int(child.local_id), child.move_from or obs_id) \
                        != rebase.shown_child_state.get(f'{child.kind}:{int(child.local_id)}'):
                    reason = 'child_changed'
                    break
        if not reason:
            current = state.review_ids(cursor, obs_id)
            shown = dict(rebase.shown_review_ids)
            for stored in set(rebase.covered_reviews) | set(rebase.end_reviews):
                if shown.get(stored) != current.get(stored):
                    reason = 'review_changed'
            # A review opened since the comparison over a decided unit (a new
            # collective or whole-row review included) refuses the Apply.
            child_keys = {key for child in rebase.children for key in child.unit_keys}
            if any(key in current for child in rebase.children for key in child.guard_keys):
                reason = 'review_opened'        # a photo linked only for its measurement
            for stored, review_id in current.items():
                if stored in shown:
                    continue
                name = state._review_unit_name(stored)
                if name == state.WHOLE_ROW_REVIEW or stored in child_keys \
                        or (child_keys and name in {'images', 'measurements'}) \
                        or (rebase.statistics and name == 'spore_statistics') \
                        or (rebase.guess_decided and name in {'species_guess', 'identity'}) \
                        or name in set(rebase.local_units) | set(rebase.cloud_units) | set(rebase.restate_units):
                    reason = 'review_opened'
        if reason:
            conn.rollback()
            return CommitResult(False, reason)

        generation = int(rebase.link_generation)
        if rebase.install_link:
            cursor.execute('UPDATE observations SET cloud_id = ? WHERE id = ?', (rebase.cloud_id, obs_id))
        if rebase.end_reviews:
            ending = sorted(rebase.end_reviews)
            cursor.execute(
                'DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit IN ('
                + ','.join('?' for _ in ending) + ')', (obs_id, *ending),
            )
        if rebase.install_link:
            # The keyed copy is the create's own row: its marker ends.
            state.delete_create_marker(cursor, obs_id)
        inserted: dict[tuple[str, str], int] = {}
        for child in rebase.children:
            table = 'images' if child.kind == 'photo' else 'spore_measurements'
            if child.insert is not None:
                local_child = _insert_downloaded_child(cursor, obs_id, child, inserted)
                if local_child is None:
                    conn.rollback()
                    return CommitResult(False, 'child_download')
                inserted[(child.kind, str(child.cloud_id))] = local_child
            if child.deletion is not None:
                shown_row = {'id': child.cloud_id or child.absent_cloud_id, 'sync_key': child.sync_key}
                queued = state.queued_deletion_of(state.queued_measurement_deletions(cursor, obs_id), shown_row)
                if child.deletion and queued is None:
                    conn.rollback()
                    return CommitResult(False, 'deletion_cancelled')
                if child.deletion:      # (of the row and on the photo the comparison showed)
                    cursor.execute('UPDATE measurement_tombstones SET deleted_cloud_id = ?, deleted_image_cloud_id = ? '
                                   'WHERE id = ?', (child.cloud_id, child.parent_cloud_id, queued['id']))
                elif queued is not None:
                    state.end_measurement_deletion(cursor, queued['id'])
            if child.move_from and not _move_photo_here(cursor, obs_id, child, generation):
                conn.rollback()
                return CommitResult(False, 'child_link')
            here = f' AND observation_id = {obs_id}' if child.kind == 'photo' else ''
            if child.absent_cloud_id and cursor.execute(
                    f'SELECT 1 FROM {table} WHERE cloud_id = ?{here} LIMIT 1',
                    (str(child.absent_cloud_id),)).fetchone():
                # Downloaded since the comparison (R2c round 1 item 10): the
                # choice was made about a row that is not cloud-only any more.
                conn.rollback()
                return CommitResult(False, 'child_state')
            if child.unlink_cloud_id and child.local_id:
                cursor.execute(f'UPDATE {table} SET cloud_id = NULL WHERE id = ? AND cloud_id = ?',
                               (int(child.local_id), str(child.unlink_cloud_id)))
                if cursor.rowcount != 1:
                    conn.rollback()
                    return CommitResult(False, 'child_link')
                cursor.execute('DELETE FROM child_sync_baselines WHERE kind = ? AND cloud_id = ?',
                               (child.kind, str(child.unlink_cloud_id)))
            if child.link and child.local_id:
                cursor.execute(
                    f"UPDATE {table} SET cloud_id = ? WHERE id = ? AND TRIM(COALESCE(cloud_id, '')) = '' "
                    f'AND sync_key = ?', (child.cloud_id, int(child.local_id), child.sync_key),
                )
                if cursor.rowcount != 1:
                    conn.rollback()
                    return CommitResult(False, 'child_link')
            if child.local_columns and child.local_id:
                columns = sorted(child.local_columns)
                cursor.execute(
                    f"UPDATE {table} SET {', '.join(f'{c} = ?' for c in columns)} WHERE id = ?",
                    [*(child.local_columns[c] for c in columns), int(child.local_id)],
                )
        from database.models import MeasurementDB

        before = MeasurementDB.shared_spore_statistics_text(cursor, obs_id)
        for kind, row_id in rebase.withdraw_kept:
            state.withdraw_kept_local(cursor, kind, row_id)
        for kind, row_id, entry in rebase.kept_local:
            state.record_kept_local(cursor, kind, row_id, entry)
        edit_seq = int(rebase.edit_seq)
        local_units = set(rebase.local_units)
        # The statistics text follows what the user keeps only here, uploads
        # after all or moves here (owner decision 2026-12-23 A).
        stored = cursor.execute('SELECT spore_statistics FROM observations WHERE id = ?', (obs_id,)).fetchone()[0]
        text = MeasurementDB.shared_spore_statistics_text(cursor, obs_id)
        moved_here = text is not None and any(child.move_from for child in rebase.children)
        if rebase.statistics or ((stored or None) != text and (moved_here or text != before)):
            if text is None and before is None and not any(child.deletion for child in rebase.children) \
                    and not cursor.execute(
                        'SELECT 1 FROM spore_measurements m JOIN images i ON i.id = m.image_id '
                        "WHERE i.observation_id = ? AND COALESCE(LOWER(m.measurement_type), '') <> 'calibration' "
                        'LIMIT 1', (obs_id,)).fetchone():
                # Nothing to recompute from: existing statistics are never
                # cleared by a recompute.
                conn.rollback()
                return CommitResult(False, 'no_statistics_source')
            cursor.execute('UPDATE observations SET spore_statistics = ? WHERE id = ?', (text, obs_id))
            if (text or None) != (rebase.cloud_observation.get('spore_statistics') or None):
                local_units.add('spore_statistics')
        if rebase.cloud_fields:
            # Last of the checks that can refuse: the observation writer may
            # rename the observation's image folder on disk (a taxon change),
            # which a rollback would not undo.
            rebase.apply_cloud_fields(cursor)
        # The observation's own baseline; each decided child row gets its own
        # below (R2a: no child arrays in the observation baseline).
        state.write_baseline(cursor, obs_id, rebase.cloud_id, rebase.baseline_text, generation)
        for child in rebase.children:
            if child.cloud_id and child.baseline is not None:
                state.write_child_baseline(
                    cursor, kind=child.kind, cloud_id=child.cloud_id, observation_id=obs_id,
                    link_generation=generation,
                    local_id=child.local_id or inserted.get((child.kind, str(child.cloud_id))),
                    row_version=child.row_version, snapshot=child.baseline,
                )
        retired = sorted(set(rebase.cloud_units) - local_units - set(rebase.restate_units))
        if retired:
            cursor.execute(
                'DELETE FROM observation_sync_intents WHERE observation_id = ? AND unit IN ('
                + ','.join('?' for _ in retired) + ')', (obs_id, *retired),
            )
        if local_units or rebase.restate_units:
            # A new revision for the recorded choices: an earlier stopped
            # narrowing of the same edit does not hold a narrowing the user
            # chose now (its marker is the intent id), and every sync that
            # read the row before this commit is refused by its guard.
            edit_seq = state._bump_edit_seq(cursor, obs_id)
        current = cursor.execute('SELECT * FROM observations WHERE id = ?', (obs_id,))
        names = [d[0] for d in current.description]
        local_row = dict(zip(names, current.fetchone()))
        now = datetime.now(timezone.utc).isoformat()
        for unit in sorted(local_units | set(rebase.restate_units)):
            context = dict(rebase.restate_context.get(unit) or {'restate': True}) \
                if unit in rebase.restate_units else {
                    dep: state._unit_value(local_row, dep) for dep in state.UNIT_DEPENDENCIES.get(unit, ())}
            if unit in rebase.restate_units:
                # The dependency's own intent of this revision: any later edit
                # of it supersedes the intent id and ends the restatement.
                context['dependency_intent'] = edit_seq
            if unit in local_units:
                context['chosen'] = True        # the user's choice (``save_linked_observation``)
            cursor.execute(
                'INSERT INTO observation_sync_intents '
                '(observation_id, unit, intent_id, value, context, moves, created_at) VALUES (?, ?, ?, ?, ?, 0, ?) '
                'ON CONFLICT(observation_id, unit) DO UPDATE SET intent_id = excluded.intent_id, '
                'value = excluded.value, context = excluded.context, created_at = excluded.created_at',
                (obs_id, unit, edit_seq, state._value_text(state._unit_value(local_row, unit)),
                 state._value_text(context), now),
            )
        if any(child.pending for child in rebase.children):
            cursor.execute('UPDATE observations SET sync_child_pending = sync_child_pending + 1 WHERE id = ?',
                           (obs_id,))
        if rebase.forget_photo_signatures:
            state.forget_photo_media_signatures(cursor, image_ids=rebase.forget_photo_signatures)
        if rebase.cancel_removals and state._table_exists(cursor, 'image_tombstones'):
            cursor.execute('DELETE FROM image_tombstones WHERE delete_synced_at IS NULL '
                           'AND (deleted_observation_cloud_id = ? OR deleted_observation_cloud_id IS NULL) '
                           'AND deleted_cloud_id IN (' + ','.join('?' for _ in rebase.cancel_removals) + ')',
                           (str(rebase.cloud_id), *rebase.cancel_removals))
        for key, value in (rebase.write_settings or {}).items():
            cursor.execute('INSERT INTO settings (key, value) VALUES (?, ?) '
                           'ON CONFLICT(key) DO UPDATE SET value = excluded.value', (str(key), str(value)))
        if any(child.download and child.kind == 'photo' for child in rebase.children) \
                and 'synced_at' in state._columns(cursor, 'observations'):
            # The next pull reads the row again and downloads the bytes of
            # the photos inserted here.
            cursor.execute('UPDATE observations SET synced_at = NULL WHERE id = ?', (obs_id,))
        state.refresh_sync_status(cursor, obs_id)
        status_row = cursor.execute('SELECT sync_status FROM observations WHERE id = ?', (obs_id,)).fetchone()
        conn.commit()
        return CommitResult(True, '', None, str(status_row[0]) if status_row and status_row[0] else None)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def install_downloaded_photo(*, observation_id: int, cloud_observation_id: str, link_generation: int,
                             image_id: int, cloud_photo_id: str, old_path: str, new_path: str) -> dict | None:
    """Install a downloaded file as a linked photo's working file (V2): the
    install is recorded with the old file's generation in one commit, and a
    second commit points the row at the new file only while the old one is
    unchanged, the row still names it, the observation is still bound to
    the same cloud observation and link generation, the photo is still that
    cloud photo's, and no review locks it. Returns the installed file's
    generation; ``None`` when the install was dropped (both files kept)."""
    from pathlib import Path

    if str(old_path or '').strip() and Path(str(old_path)).exists():
        return None                 # the missing file came back while it was downloaded: kept, not replaced
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        install_id = state.stage_file_install(conn.cursor(), image_id=int(image_id), reason='materialize',
                                              old_path=str(old_path or ''), new_path=str(new_path))
        conn.commit()
    finally:
        conn.close()

    def allowed(cursor, row) -> bool:
        bound = cursor.execute('SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?',
                               (int(observation_id),)).fetchone()
        if bound is None or (str(bound[0] or '').strip(), int(bound[1] or 0)) != (
                str(cloud_observation_id or '').strip(), int(link_generation)):
            return False
        if int(row['observation_id'] or 0) != int(observation_id) \
                or str(row['cloud_id'] or '').strip() != str(cloud_photo_id or '').strip():
            return False
        return not review_lock(cursor, int(observation_id), [state.photo_unit(cloud_photo_id)], AUTOMATIC)

    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        installed = state.finish_file_install(cursor, install_id, allowed=allowed)
        if installed is not None:
            # Its file receipt goes with the switch: a crash, or a held
            # measurement that keeps the photo waiting, never makes the
            # downloaded copy look like a local replacement to upload.
            previous = state.photo_media_entry(cursor, int(image_id)) or {'image': {'id': int(image_id)},
                                                                          'measurements': []}
            state.store_photo_media_entry(cursor, int(observation_id), int(image_id), {
                **previous, 'image': {**dict(previous.get('image') or {}), 'filepath': dict(installed)}})
        conn.commit()
    finally:
        conn.close()
    return installed
