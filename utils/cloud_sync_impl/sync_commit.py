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


# The user's resolution being acknowledged (``resolution_scope``): only it
# may apply, re-baseline or end a reviewed unit, and only the reviews it
# showed the user. Outside it every sync commit is automatic and the review
# rule holds (owner decision 2026-12-17).
#
# The review generation (round 10): a resolution captures, per observation,
# the reviews it shows (``ReviewStamp`` by stored unit name) when it starts.
# Every commit compares the row's reviews with that capture inside its own
# transaction: a review opened since, or one that turned unread (a cloud
# value nobody has seen), is *fresh*. A fresh review is the review rule's
# for the resolution too: its unit is not applied, re-baselined or sent,
# and the review stays open. Reviews the resolution itself records are
# added to its capture.
class _Scope:
    def __init__(self):
        self.shown: dict[int, dict[str, int]] = {}


_RESOLUTION_SCOPE: contextvars.ContextVar[_Scope | None] = contextvars.ContextVar("resolution_scope", default=None)


def review_stamps(cursor, observation_id: int) -> dict[str, int]:
    """The row's reviews by stored unit name: whether each is read (1) or
    unread (0)."""
    try:
        rows = cursor.execute(
            "SELECT unit, cloud_read FROM observation_sync_reviews WHERE observation_id = ?",
            (int(observation_id),),
        ).fetchall()
    except sqlite3.OperationalError:
        return {}
    return {str(row[0]): int(row[1] or 0) for row in rows}


def _reviews_at(observation_id: int) -> dict[str, int]:
    conn = get_connection()
    try:
        return review_stamps(conn.cursor(), int(observation_id))
    finally:
        conn.close()


def _narrowing_review_units(observation_id: int) -> set[str]:
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT unit FROM observation_sync_reviews WHERE observation_id = ? AND reasons LIKE ?",
            (int(observation_id), '%privacy_narrowing_saved%'),
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    finally:
        conn.close()
    return {str(row[0]) for row in rows}


def _is_fresh(shown: dict, unit: str, read: int) -> bool:
    return unit not in shown or (int(shown[unit]) == 1 and int(read) == 0)


class resolution_scope:
    """Run (the acknowledgement of) a user's resolution of
    ``observation_id``: it may decide the reviewed units it showed and end
    their reviews. ``shown``: the capture to use (a resolution finished
    later); ``known_units``: only these units were shown (the dialog's
    comparison). Nested scopes share the outer capture."""

    def __init__(self, observation_id: int | None = None, *, shown: dict | None = None,
                 known_units=None, admit_narrowing: bool = False):
        self._admit_narrowing = bool(admit_narrowing)
        self._observation_id = None if observation_id is None else int(observation_id)
        self._shown = shown
        self._known = None if known_units is None else {state._review_unit_name(u) for u in known_units}

    def __enter__(self):
        outer = _RESOLUTION_SCOPE.get()
        scope = outer if outer is not None else _Scope()
        obs_id = self._observation_id
        if obs_id is not None and obs_id not in scope.shown:
            if self._shown is not None:
                capture = {str(unit): int(read) for unit, read in dict(self._shown).items()}
            else:
                capture = _reviews_at(obs_id)
            if self._known is not None:
                # (A plan that chose the visibility: a privacy narrowing's
                # review is that choice's own, saved by this or an earlier
                # pass of the resolution, not unseen.)
                narrowed = _narrowing_review_units(obs_id) if self._admit_narrowing else set()
                capture = {unit: read for unit, read in capture.items()
                           if state._review_unit_name(unit) in self._known or unit in narrowed}
            scope.shown[obs_id] = capture
        self._token = _RESOLUTION_SCOPE.set(scope)
        return self

    def __exit__(self, *exc):
        _RESOLUTION_SCOPE.reset(self._token)
        return False


class outside_resolution_scope:
    """Run an automatic step (a recovery, a retry) inside a resolution as
    automatic: the review rule holds in full."""

    def __enter__(self):
        self._token = _RESOLUTION_SCOPE.set(None)
        return self

    def __exit__(self, *exc):
        _RESOLUTION_SCOPE.reset(self._token)
        return False


def in_resolution_scope() -> bool:
    return _RESOLUTION_SCOPE.get() is not None


def _shown_for(observation_id: int, cursor=None) -> dict[str, int] | None:
    scope = _RESOLUTION_SCOPE.get()
    if scope is None:
        return None
    obs_id = int(observation_id)
    if obs_id not in scope.shown:
        # A row the resolution did not name (a global queue it drains, a
        # repair): it showed none of its reviews, so all of them hold.
        scope.shown[obs_id] = {}
    return scope.shown[obs_id]


def shown_reviews(observation_id: int) -> dict[str, int] | None:
    """The reviews the running resolution showed for this row (``None``
    outside a resolution)."""
    shown = _shown_for(observation_id)
    return None if shown is None else dict(shown)


def fresh_review_units(cursor, observation_id: int, shown: dict | None) -> set[str]:
    """Review units opened (or turned unread) since ``shown`` was captured."""
    return {state._review_unit_name(unit) for unit, read in review_stamps(cursor, observation_id).items()
            if _is_fresh(shown or {}, unit, read)}


def automatic_review_units(cursor, observation_id: int) -> set[str]:
    """The review units this commit must leave alone: every reviewed unit
    outside a user's resolution; inside one, the fresh ones."""
    shown = _shown_for(observation_id, cursor)
    if shown is None:
        return set(state.review_units(cursor, int(observation_id)))
    return fresh_review_units(cursor, observation_id, shown)


def _note_own_reviews(cursor, observation_id: int, names, fresh: set[str]) -> None:
    """Reviews a resolution records itself join its capture (a fresh one
    stays fresh)."""
    shown = _shown_for(observation_id, cursor)
    if shown is None:
        return
    current = review_stamps(cursor, observation_id)
    for name in names:
        if name in current and state._review_unit_name(name) not in fresh:
            shown[name] = current[name]


def children_locked(observation_id: int) -> bool:
    """Whether a path must leave this observation's children alone (a review
    holds them; the review rule). A user's resolution may write them unless a
    child review is fresh."""
    conn = get_connection()
    try:
        return child_review_holds(conn.cursor(), observation_id)
    finally:
        conn.close()


def child_review_holds(cursor, observation_id: int) -> bool:
    """``children_locked`` on the caller's transaction."""
    shown = _shown_for(observation_id, cursor)
    if shown is None:
        return bool(state.child_writes_reviewed(cursor, int(observation_id)))
    return bool(fresh_review_units(cursor, observation_id, shown) & state.CHILD_REVIEW_UNITS)


def sends_reviewed_unit(observation_id: int, attempt: dict) -> bool:
    """Whether an automatic resend of ``attempt`` would send a reviewed unit."""
    if attempt.get('scope') == 'visibility_only':
        return False
    conn = get_connection()
    try:
        cursor = conn.cursor()
        fresh = _attempt_fresh_units(cursor, int(observation_id), attempt)
        if fresh is not None:
            # A resolution's own save: only a review it did not show stops it.
            return bool(fresh) and _sends_reviewed_unit(cursor, int(observation_id), attempt, only=fresh)
        return _sends_reviewed_unit(cursor, int(observation_id), attempt)
    finally:
        conn.close()


def attempt_shown_reviews(observation_id: int, attempt: dict) -> dict[str, int] | None:
    """The reviews a resolution's attempt showed (for its later settle)."""
    if attempt.get('shown_reviews') is not None:
        return dict(attempt['shown_reviews'])
    conn = get_connection()
    try:
        since = str(attempt.get('created_at') or '')
        return {str(row[0]): int(row[1] or 0) for row in conn.execute(
            "SELECT unit, cloud_read FROM observation_sync_reviews "
            "WHERE observation_id = ? AND recorded_at <= ?", (int(observation_id), since)).fetchall()}
    finally:
        conn.close()


def _attempt_fresh_units(cursor, observation_id: int, attempt: dict) -> set[str] | None:
    """For a resolution's save, the reviews it did not show (``None`` for an
    automatic save: every review counts)."""
    shown = _shown_for(observation_id, cursor)
    if shown is None and attempt.get('explicit_resolution'):
        shown = attempt.get('shown_reviews')
        if shown is None:
            # (An attempt recorded before the capture existed: the reviews
            # recorded up to it count as shown.)
            since = str(attempt.get('created_at') or '')
            shown = {str(row[0]): int(row[1] or 0) for row in cursor.execute(
                "SELECT unit, cloud_read FROM observation_sync_reviews "
                "WHERE observation_id = ? AND recorded_at <= ?", (int(observation_id), since)).fetchall()}
    if shown is None:
        return None
    return fresh_review_units(cursor, observation_id, shown)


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
    baseline_revision: int | None = None  # the baseline revision read (None: not checked)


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
        _current_baseline_revision(int(data["id"])),
    )


def _current_baseline_revision(observation_id: int) -> int | None:
    conn = get_connection()
    try:
        revision = state.baseline_revision(conn.cursor(), int(observation_id))
        conn.commit()
        return revision
    except sqlite3.OperationalError:
        return None
    finally:
        conn.close()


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
        _current_baseline_revision(int(row["id"])),
    )


@state._self_healing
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
    review_replaces: bool = False,
    keep_create_marker: bool = False,
    link_requires_read: bool = False,
    hold: bool = False,
    child_pending: bool = False,
    install_cloud_id: str | None = None,
    expected_baseline_revision: int | None = None,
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
    - ``expected_baseline_revision``: also refuse when another writer stored
      a baseline since this one read it (a slow media materializer must not
      restore an older baseline, D0 §13.7).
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
        expected_revision = (
            expected_baseline_revision if expected_baseline_revision is not None
            else guard.baseline_revision
        )
        if expected_revision is not None and state.baseline_revision(cursor, obs_id) != int(expected_revision):
            # Another sync result was committed since this one read the row
            # (a resolution beside a background pull): never restore an
            # older baseline or review over it (D0 §13.7).
            conn.rollback()
            return CommitResult(False, "baseline_revision")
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
                kept = automatic_review_units(cursor, obs_id)
                text = state.protected_baseline(baseline, state.load_baseline(cursor, cloud_id), kept) \
                    if kept else baseline
                if text is not None:
                    state.write_baseline(cursor, obs_id, cloud_id, text, generation)
            if install_cloud_id is not None:
                if not keep_create_marker:
                    _hand_over_create(cursor, obs_id, cloud_id, generation, create_attempt)
                if not isinstance(review, _Unset) and review:
                    # The link's review never depends on the read (an
                    # adoption link's unread review comes with the link).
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
        shown = _shown_for(obs_id, cursor)
        protected = automatic_review_units(cursor, obs_id)
        fresh = set(protected) if shown is not None else set()
        if shown is not None and review_replaces and not isinstance(review, _Unset) and review:
            # A resolution that leaves reviews open keeps their units'
            # baselines too (only what it decided moves on).
            protected |= {state._review_unit_name(unit) for unit in review}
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
        if not isinstance(review, _Unset):
            if shown is not None and (not review or review_replaces):
                # The resolution's acknowledgement ends the reviews it showed
                # and decided, checked here, in its own transaction: a review
                # opened (or turned unread) since stays, whatever it decided.
                keep = {state._review_unit_name(unit) for unit in (review or ())}
                ending = [unit for unit, read in review_stamps(cursor, obs_id).items()
                          if not _is_fresh(shown, unit, read) and state._review_unit_name(unit) not in keep]
                if ending:
                    if cloud_id and state.adoption_review_open(cursor, obs_id):
                        adoption_before = True
                    else:
                        adoption_before = False
                    cursor.execute(
                        "DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit IN ("
                        + ",".join("?" for _ in ending) + ")", (obs_id, *ending),
                    )
                    if adoption_before and not state.adoption_review_open(cursor, obs_id):
                        # The user's resolution of an adoption review ends it:
                        # the create marker kept through the link ends with it.
                        state.delete_create_marker(cursor, obs_id)
            if review:
                state.record_review(cursor, obs_id, review, reasons=review_reasons, unread=review_unread)
                _note_own_reviews(cursor, obs_id, {state._review_unit_name(u) for u in review}, fresh)
            elif shown is None and not protected:
                # (Automatic, with no review open: nothing to end.)
                cursor.execute("DELETE FROM observation_sync_reviews WHERE observation_id = ?", (obs_id,))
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
    """End the create marker; store its phase-2 attempt, if any, bound to the
    baseline revision this transaction leaves (D0 §10)."""
    state.delete_create_marker(cursor, obs_id)
    if attempt is None:
        return
    record = dict(attempt)
    if not state.store_save_attempt(cursor, obs_id, record):
        state.create_attempt_carrier(cursor, obs_id, cloud_id, generation, record)
    record["baseline_revision"] = state.baseline_revision(cursor, obs_id)
    state.store_save_attempt(cursor, obs_id, record)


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
    guard = SyncGuard(int(observation_id), int(edit_seq), None, int(link_generation))  # no baseline check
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

def _attempt_sends_reviewed(cursor, obs_id: int, attempt: dict) -> bool:
    fresh = _attempt_fresh_units(cursor, obs_id, attempt)
    if fresh is not None:
        return bool(fresh) and _sends_reviewed_unit(cursor, obs_id, attempt, only=fresh)
    return _sends_reviewed_unit(cursor, obs_id, attempt)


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


def record_save_attempt(guard: SyncGuard, attempt: dict) -> CommitResult:
    """Persist an attempt before it is dispatched, in its own commit.

    Refused (nothing recorded, the row held) when the row moved since the
    classification read it: a user edit, an unlink or reset, another
    baseline, or an attempt already outstanding (one save per observation,
    D0 decision b). The request is then never sent; the row is classified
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
        elif guard.baseline_revision is not None and state.baseline_revision(cursor, obs_id) != int(guard.baseline_revision):
            reason = "baseline_revision"
        elif state.load_save_attempt(cursor, obs_id) is not None:
            reason = "attempt"
        elif edit_seq != guard.edit_seq:
            reason = "edit_seq"
        elif attempt.get('scope') != 'visibility_only' and _attempt_sends_reviewed(cursor, obs_id, attempt):
            # The review rule: no automatic save sends a reviewed unit (the
            # privacy narrowing, a save of its own scope, is the exception).
            reason = "review"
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
            state.record_review(cursor, int(observation_id), review, reasons=review_reasons)
            if review_unread:
                # The cloud value cannot be told apart from the base (changed
                # and changed back): no automatic send decides it, the user does.
                cursor.executemany(
                    "UPDATE observation_sync_reviews SET cloud_read = 0 WHERE observation_id = ? AND unit = ?",
                    [(int(observation_id), str(unit)) for unit in review],
                )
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
