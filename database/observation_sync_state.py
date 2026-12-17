"""Local observation sync state (sync-integrity package B2, 2026-12-16).

The per-row state the desktop keeps about what still has to reach the cloud,
and the only code that writes it. Specification:
``docs/plans/active/2026-12-14-sync-intent-spec.md`` (the local half) and
``docs/plans/active/2026-12-14-sync-integrity-audit.md`` §9 B2.

Per observation:

- ``sync_edit_seq``: the local revision. Every **user** content edit, of the
  observation or of one of its children, increments it in the same
  transaction as the edit. Sync-owned writes never do. Every sync commit
  derived from a read is conditional on the value it read (the guard).
- ``observation_sync_intents``: one live intent per unit the user changed
  (the unit's new local value and the dependency values it was decided
  for). A newer edit supersedes it. Intents are retired only by a guarded
  sync commit that settles the row.
- ``sync_child_pending``: child media or measurement work is waiting (a
  counter). It is separate from intents: a child edit or the pending-image
  scan increments it, and only a push that actually synced the media clears
  it, and only if no new mark arrived since that push read the row.
- ``sync_held``: the row must be read and classified again before it can
  count as clean (a legacy dirty row, failed or partial work, a commit that
  was refused, work left after a merge).
- ``observation_sync_reviews``: units waiting for the user's choice. A
  review is its own state: an ordinary edit never clears it (audit D7); it
  ends only by a resolution, or by a classification that finds the sides
  converged.
- ``sync_link_generation``: incremented by unlink and account reset, which
  also clear the link, the intents, the reviews and the baseline. Link
  installation and every sync commit compare it, so work started for an old
  binding can never put a link or a baseline back.
- ``observation_sync_baselines``: the baseline snapshot, one row per linked
  observation, bound to the observation, ``cloud_id`` and link generation it
  was stored for. It replaces the ``settings`` key/value snapshots. A row
  with no observation is an unbound seed (tests, the repair script): it is
  read only while no local observation is linked to that ``cloud_id``.

``sync_status`` stays as the column the UI and the push selection read, but it
is no longer an input anyone stamps: it is derived from the state above, in
the same transaction as every change to it (``refresh_sync_status``).

This module is pure SQLite (no imports from ``database.models`` or
``utils``), so the schema helpers and the model writers can both use it.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone

# ── Units (provisional until the C1 field registry) ──────────────────────────
# Local columns grouped into reconciliation units (D0 §1.1). C1's registry is
# the single source for these; B2 needs only the grouping to record intents.

UNIT_COLUMNS: dict[str, tuple[str, ...]] = {
    "identity": (
        "genus", "species", "common_name", "species_guess",
        "sporely_taxon_id", "scientific_name_snapshot", "taxon_rank_snapshot",
        "taxon_identity_state", "taxon_identity_proof",
        "taxon_identity_source_system", "taxon_identity_namespace",
        "taxon_identity_external_id", "taxon_identity_raw_external_id",
        "taxon_identity_provenance",
    ),
    "assessment": ("red_list_category", "red_list_categories_json"),
    "point": ("gps_latitude", "gps_longitude", "location_source", "location_status"),
    "geography": ("country_code",),
    "visibility": ("sharing_scope", "location_public"),
    "ai_selection": (
        "ai_selected_service", "ai_selected_taxon_id", "ai_selected_scientific_name",
        "ai_selected_probability", "ai_selected_at",
    ),
}
UNIT_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    "assessment": ("identity",),
    "geography": ("point",),
}
# Preserve-only: no intent, no writer, never sent (intent spec §2).
PRESERVE_ONLY_COLUMNS = frozenset({"region_id"})
# Columns that are never content: bookkeeping, links and local caches.
NON_CONTENT_COLUMNS = frozenset({
    "id", "created_at", "updated_at", "folder_path", "cloud_id", "sync_key",
    "sync_status", "synced_at", "sync_error_code", "sync_error_message",
    "sync_blocked_reason", "sync_blocked_at", "sync_edit_seq", "sync_held",
    "sync_child_pending", "sync_link_generation", "legacy_recovery_pending",
    "mosaic_signature", "ai_state_json",
})

_COLUMN_UNIT = {column: unit for unit, columns in UNIT_COLUMNS.items() for column in columns}

STATE_COLUMNS = (
    ("sync_edit_seq", "INTEGER NOT NULL DEFAULT 0"),
    ("sync_link_generation", "INTEGER NOT NULL DEFAULT 0"),
    ("sync_held", "INTEGER NOT NULL DEFAULT 0"),
    ("sync_child_pending", "INTEGER NOT NULL DEFAULT 0"),
)

# D3 columns of ``observation_sync_baselines`` (sync-integrity D3).
BASELINE_D3_COLUMNS = (
    ("row_version", "INTEGER"),
    ("attempt", "TEXT"),
)

# Unit name of a review that covers the whole row (a keyed-copy adoption
# conflict, a missing image baseline): the classifier reported no field.
WHOLE_ROW_REVIEW = "*"

LEGACY_SNAPSHOT_SETTING_PREFIX = "sporely_cloud_snapshot_obs_"
# Written last, in the migration's transaction: the backfill ran.
_MIGRATION_MARKER = "b2_migration"
_LEGACY_REVIEW_MARKER = "conflict_review_pending"


def unit_for_column(column: str) -> str | None:
    """The unit a local column belongs to; ``None`` for non-content columns."""
    name = str(column or "").strip()
    if not name or name in NON_CONTENT_COLUMNS or name in PRESERVE_ONLY_COLUMNS:
        return None
    return _COLUMN_UNIT.get(name, name)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _columns(cursor, table: str) -> set[str]:
    try:
        cursor.execute(f"PRAGMA table_info({table})")
    except sqlite3.OperationalError:
        return set()
    return {str(row[1] or "") for row in cursor.fetchall()}


def _table_exists(cursor, table: str) -> bool:
    cursor.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,))
    return cursor.fetchone() is not None


def _value_text(value) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), default=str)


def _self_healing(function):
    """Create the state on first use in a database that was never migrated
    (opened without ``init_database``), then run ``function`` again.

    The normal path costs nothing: only a missing table or column triggers
    the idempotent ``ensure_observation_sync_state_schema``.
    """
    import functools

    @functools.wraps(function)
    def wrapper(cursor, *args, **kwargs):
        try:
            return function(cursor, *args, **kwargs)
        except sqlite3.OperationalError as exc:
            text = str(exc)
            if (
                "no such table: observation_sync_" not in text
                and "no such column: sync_" not in text
                and "no such column: attempt" not in text
                and "no such column: row_version" not in text
                and "no such column: b.attempt" not in text
            ):
                raise
            ensure_observation_sync_state_schema(cursor, backfill=False)
            return function(cursor, *args, **kwargs)
    return wrapper


# ── Schema and migration ─────────────────────────────────────────────────────

def ensure_observation_sync_state_schema(cursor, *, backfill: bool = True) -> dict[str, int]:
    """Add the B2 state and migrate older sync state once. Idempotent.

    Explicit backfill, in the caller's transaction, the first time the state
    columns are added:

    - every ``settings`` snapshot whose ``cloud_id`` is the ``cloud_id`` of a
      local observation moves to ``observation_sync_baselines`` with that
      observation; the moved keys are deleted. A snapshot no observation is
      linked to is unreachable and is dropped.
    - every linked row stamped ``dirty`` becomes held and child-pending: it
      is read and classified on the next sync before it can count as clean,
      and its media waits for the next sync that sends media (it may hold a
      media edit nobody can tell apart). Its per-unit candidate intents are
      the repair script's (``tools/sync_b2_repair.py``), which can run the
      real classifier.
    - blocked, clean and unlinked rows keep their state.

    ``backfill=False`` adds the structure only (the self-healing first use
    in a database ``init_database`` never migrated).

    Returns counts of what moved.
    """
    counts = {"baselines": 0, "dropped_snapshots": 0, "held": 0, "reviews": 0}
    connection = getattr(cursor, "connection", None)
    if backfill and connection is not None and not connection.in_transaction:
        # All or nothing: an interrupted migration leaves no column, table or
        # half-moved snapshot behind (SQLite DDL is transactional).
        cursor.execute("BEGIN")
    has_observations = _table_exists(cursor, "observations")
    columns = _columns(cursor, "observations") if has_observations else set()
    for name, definition in STATE_COLUMNS:
        if has_observations and name not in columns:
            cursor.execute(f"ALTER TABLE observations ADD COLUMN {name} {definition}")
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS observation_sync_baselines (
            cloud_id TEXT PRIMARY KEY,
            observation_id INTEGER
                REFERENCES observations(id) ON DELETE CASCADE,
            link_generation INTEGER NOT NULL DEFAULT 0,
            revision INTEGER NOT NULL DEFAULT 1,
            snapshot TEXT NOT NULL,
            stored_at TEXT
        )
        """
    )
    cursor.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_observation_sync_baselines_observation "
        "ON observation_sync_baselines(observation_id) WHERE observation_id IS NOT NULL"
    )
    # D3: the acknowledged cloud ``row_version`` of the stored baseline, and
    # the persisted ``save_observation`` attempt (D0 §7.2), at most one per
    # observation, on the same row: written and consumed only together with
    # the baseline it was classified against.
    baseline_columns = _columns(cursor, "observation_sync_baselines")
    for name, definition in BASELINE_D3_COLUMNS:
        if name not in baseline_columns:
            cursor.execute(f"ALTER TABLE observation_sync_baselines ADD COLUMN {name} {definition}")
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS observation_sync_intents (
            observation_id INTEGER NOT NULL
                REFERENCES observations(id) ON DELETE CASCADE,
            unit TEXT NOT NULL,
            intent_id INTEGER NOT NULL,
            value TEXT,
            context TEXT,
            moves INTEGER NOT NULL DEFAULT 0,
            created_at TEXT,
            PRIMARY KEY (observation_id, unit)
        )
        """
    )
    cursor.execute(
        "CREATE TABLE IF NOT EXISTS observation_sync_meta (key TEXT PRIMARY KEY, value TEXT)"
    )
    # D3: the frozen create marker (D0 §10), one per unlinked observation
    # whose INSERT may have been sent. Its own table: it exists before the
    # cloud row (and its id) does, so it cannot ride on a baseline row. Rows
    # created by older builds have none and keep the pre-marker create.
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS observation_sync_create_markers (
            observation_id INTEGER PRIMARY KEY
                REFERENCES observations(id) ON DELETE CASCADE,
            sync_key TEXT NOT NULL,
            link_generation INTEGER NOT NULL DEFAULT 0,
            state TEXT NOT NULL,
            marker TEXT NOT NULL,
            created_at TEXT
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS observation_sync_reviews (
            observation_id INTEGER NOT NULL
                REFERENCES observations(id) ON DELETE CASCADE,
            unit TEXT NOT NULL,
            review_generation INTEGER NOT NULL DEFAULT 1,
            cloud_read INTEGER NOT NULL DEFAULT 1,
            reasons TEXT,
            recorded_at TEXT,
            PRIMARY KEY (observation_id, unit)
        )
        """
    )
    if not backfill or not has_observations:
        return counts
    cursor.execute("SELECT value FROM observation_sync_meta WHERE key = ?", (_MIGRATION_MARKER,))
    if cursor.fetchone() is not None:
        return counts
    columns = _columns(cursor, "observations")
    if "cloud_id" in columns and "sync_blocked_reason" in columns:
        # An unresolved review from before B2 stays a review (whole row).
        cursor.execute(
            "SELECT id FROM observations WHERE sync_blocked_reason = ? "
            "AND cloud_id IS NOT NULL AND TRIM(cloud_id) <> ''",
            (_LEGACY_REVIEW_MARKER,),
        )
        for (observation_id,) in cursor.fetchall():
            cursor.execute(
                "INSERT OR IGNORE INTO observation_sync_reviews "
                "(observation_id, unit, review_generation, cloud_read, reasons, recorded_at) "
                "VALUES (?, ?, 1, 1, ?, ?)",
                (int(observation_id), WHOLE_ROW_REVIEW, _value_text(["legacy_review"]), _now()),
            )
            counts["reviews"] += 1
        cursor.execute(
            "UPDATE observations SET sync_blocked_reason = NULL, sync_blocked_at = NULL "
            "WHERE sync_blocked_reason = ?",
            (_LEGACY_REVIEW_MARKER,),
        )
    if "cloud_id" in columns and "sync_status" in columns:
        cursor.execute(
            "UPDATE observations SET sync_held = 1, sync_child_pending = 1 "
            "WHERE cloud_id IS NOT NULL AND TRIM(cloud_id) <> '' AND sync_status = 'dirty'"
        )
        counts["held"] = max(0, cursor.rowcount or 0)
    if "cloud_id" in columns and _table_exists(cursor, "settings"):
        cursor.execute(
            "SELECT key, value FROM settings WHERE key LIKE ?",
            (f"{LEGACY_SNAPSHOT_SETTING_PREFIX}%",),
        )
        legacy = cursor.fetchall()
        for key, value in legacy:
            cloud_id = str(key)[len(LEGACY_SNAPSHOT_SETTING_PREFIX):].strip()
            snapshot = str(value or "").strip()
            cursor.execute(
                "SELECT id FROM observations WHERE cloud_id = ? ORDER BY id LIMIT 1",
                (cloud_id,),
            )
            row = cursor.fetchone() if cloud_id else None
            if row is not None and snapshot:
                cursor.execute(
                    "INSERT OR REPLACE INTO observation_sync_baselines "
                    "(cloud_id, observation_id, link_generation, revision, snapshot, stored_at) "
                    "VALUES (?, ?, 0, 1, ?, ?)",
                    (cloud_id, int(row[0]), snapshot, _now()),
                )
                counts["baselines"] += 1
            else:
                counts["dropped_snapshots"] += 1
            cursor.execute("DELETE FROM settings WHERE key = ?", (key,))
    cursor.execute(
        "INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
        (_MIGRATION_MARKER, _now()),
    )
    return counts


# ── Derived status ───────────────────────────────────────────────────────────

@_self_healing
def pending_reasons(cursor, observation_id: int) -> dict[str, bool]:
    """The separately selectable states of one row."""
    cursor.execute(
        "SELECT cloud_id, sync_status, sync_held, sync_child_pending FROM observations WHERE id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    if row is None:
        return {}
    cursor.execute(
        "SELECT EXISTS(SELECT 1 FROM observation_sync_intents WHERE observation_id = ?), "
        "EXISTS(SELECT 1 FROM observation_sync_reviews WHERE observation_id = ?)",
        (int(observation_id), int(observation_id)),
    )
    intents, reviews = cursor.fetchone()
    cursor.execute(
        "SELECT EXISTS(SELECT 1 FROM observation_sync_baselines WHERE observation_id = ? AND attempt IS NOT NULL)",
        (int(observation_id),),
    )
    (attempt,) = cursor.fetchone()
    return {
        "linked": bool(str(row[0] or "").strip()),
        "blocked": str(row[1] or "") == "blocked",
        "held": bool(row[2]),
        "child_pending": bool(row[3]),
        "intents": bool(intents),
        "review": bool(reviews),
        "attempt": bool(attempt),
    }


_PENDING_SQL = (
    "(observations.sync_held <> 0 OR observations.sync_child_pending <> 0 "
    "OR EXISTS (SELECT 1 FROM observation_sync_intents i WHERE i.observation_id = observations.id) "
    "OR EXISTS (SELECT 1 FROM observation_sync_reviews r WHERE r.observation_id = observations.id) "
    "OR EXISTS (SELECT 1 FROM observation_sync_baselines b "
    "WHERE b.observation_id = observations.id AND b.attempt IS NOT NULL))"
)


@_self_healing
def refresh_sync_status(cursor, observation_id: int | None = None) -> None:
    """Recompute ``sync_status`` of linked rows from the B2 state.

    ``blocked`` (the quota block) stays until something unblocks it; an
    unlinked row keeps its own status (the create path sends it).
    """
    where = "cloud_id IS NOT NULL AND TRIM(cloud_id) <> '' AND COALESCE(sync_status, '') <> 'blocked'"
    params: tuple = ()
    if observation_id is not None:
        where += " AND id = ?"
        params = (int(observation_id),)
    cursor.execute(
        f"UPDATE observations SET sync_status = CASE WHEN {_PENDING_SQL} "
        f"THEN 'dirty' ELSE 'synced' END WHERE {where}",
        params,
    )


_ERROR_COLUMNS = ("sync_error_code", "sync_error_message", "sync_blocked_reason", "sync_blocked_at")


def _unblock_after_user_edit(cursor, observation_id: int) -> None:
    """A user edit retries a blocked or failed row (as before B2), and never
    touches a review: review is its own state."""
    columns = _columns(cursor, "observations")
    if not {"cloud_id", "sync_status"} <= columns:
        return
    clears = "".join(f", {name} = NULL" for name in _ERROR_COLUMNS if name in columns)
    cursor.execute(
        "UPDATE observations SET "
        "sync_status = CASE WHEN sync_status = 'blocked' THEN 'dirty' ELSE sync_status END, "
        f"sync_held = CASE WHEN sync_status = 'blocked' THEN 1 ELSE sync_held END{clears} "
        "WHERE id = ? AND (cloud_id IS NOT NULL OR sync_status = 'blocked')",
        (int(observation_id),),
    )


# ── User writers ─────────────────────────────────────────────────────────────

def _bump_edit_seq(cursor, observation_id: int) -> int:
    cursor.execute(
        "UPDATE observations SET sync_edit_seq = sync_edit_seq + 1 WHERE id = ?",
        (int(observation_id),),
    )
    cursor.execute("SELECT sync_edit_seq FROM observations WHERE id = ?", (int(observation_id),))
    row = cursor.fetchone()
    return int(row[0]) if row else 0


def _unit_value(row: dict, unit: str):
    columns = UNIT_COLUMNS.get(unit, (unit,))
    return {column: row.get(column) for column in columns if column in row}


def _wire_date(value) -> str | None:
    return None if value is None else str(value)[:10]


def changed_units(before: dict, after: dict) -> list[str]:
    """Units whose local columns differ between two rows of one observation.

    A date edit that changes only the time of day is no unit change: the
    wire carries only the day (intent spec §2, §5).
    """
    units: list[str] = []
    for column in sorted(set(before) | set(after)):
        if before.get(column) == after.get(column):
            continue
        if column == "date" and _wire_date(before.get(column)) == _wire_date(after.get(column)):
            continue
        unit = unit_for_column(column)
        if unit is not None and unit not in units:
            units.append(unit)
    return units


@_self_healing
def record_local_edit(
    cursor,
    observation_id: int,
    before: dict,
    after: dict,
    *,
    shown: dict | None = None,
) -> list[str]:
    """Record a user edit of observation columns, in the edit's transaction.

    ``before`` and ``after`` are the row around the edit. ``shown`` is what
    the editor showed, when the caller knows it (intent spec §2): each
    dependency's context comes from it, else from ``before``. Writes one
    intent per changed unit (superseding a live one), increments the
    revision, and keeps any review open under a new review generation.
    Returns the changed units.
    """
    units = changed_units(before, after)
    if not units:
        return []
    obs_id = int(observation_id)
    edit_seq = _bump_edit_seq(cursor, obs_id)
    shown_row = dict(before)
    shown_row.update(dict(shown or {}))
    now = _now()
    for unit in units:
        # A dependency changed in this same save is the one the user chose
        # (a new taxon with its assessment); otherwise the one shown.
        context = {
            dep: _unit_value(after if dep in units else shown_row, dep)
            for dep in UNIT_DEPENDENCIES.get(unit, ())
        }
        moves = 0
        if unit == "point":
            moves = int(
                (shown_row.get("gps_latitude"), shown_row.get("gps_longitude"))
                != (after.get("gps_latitude"), after.get("gps_longitude"))
            )
            cursor.execute(
                "SELECT moves FROM observation_sync_intents WHERE observation_id = ? AND unit = 'point'",
                (obs_id,),
            )
            previous = cursor.fetchone()
            moves = moves or int(bool(previous and previous[0]))
        cursor.execute(
            "INSERT INTO observation_sync_intents "
            "(observation_id, unit, intent_id, value, context, moves, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(observation_id, unit) DO UPDATE SET intent_id = excluded.intent_id, "
            "value = excluded.value, context = excluded.context, moves = excluded.moves, "
            "created_at = excluded.created_at",
            (obs_id, unit, edit_seq, _value_text(_unit_value(after, unit)),
             _value_text(context), moves, now),
        )
        cursor.execute(
            "UPDATE observation_sync_reviews SET review_generation = review_generation + 1, "
            "cloud_read = 0 WHERE observation_id = ? AND unit = ?",
            (obs_id, unit),
        )
        if shown and _shown_is_stale(unit, shown, before) and (
                str(before.get("cloud_id") or "").strip() or _has_create_marker(cursor, obs_id)):
            # (Only a row with a cloud copy: a never-uploaded row has no
            # cloud value for an editor to have been stale against.)
            # Written from a value the row no longer holds (an editor left
            # open across a pull): under review, not read, so no dialog
            # opened before can resolve it (intent spec §2).
            cursor.execute(
                "INSERT INTO observation_sync_reviews "
                "(observation_id, unit, review_generation, cloud_read, reasons, recorded_at) "
                "VALUES (?, ?, 1, 0, ?, ?) "
                "ON CONFLICT(observation_id, unit) DO UPDATE SET cloud_read = 0",
                (obs_id, unit, _value_text(["stale_editor"]), now),
            )
    _unblock_after_user_edit(cursor, obs_id)
    refresh_sync_status(cursor, obs_id)
    return units


def _shown_is_stale(unit: str, shown: dict, before: dict) -> bool:
    """Whether the editor showed this unit (or a dependency of it) with a
    value the row no longer held when the edit was written."""
    for name in (unit, *UNIT_DEPENDENCIES.get(unit, ())):
        for column in UNIT_COLUMNS.get(name, (name,)):
            if column in shown and shown[column] != before.get(column):
                return True
    return False


@_self_healing
def record_local_child_edit(cursor, observation_id: int) -> None:
    """Record a user edit of a child row (image, measurement, calibration)."""
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return
    if obs_id <= 0:
        return
    _bump_edit_seq(cursor, obs_id)
    cursor.execute(
        "UPDATE observations SET sync_child_pending = sync_child_pending + 1 WHERE id = ?", (obs_id,),
    )
    _unblock_after_user_edit(cursor, obs_id)
    refresh_sync_status(cursor, obs_id)


# ── Sync-owned markers (never a user edit) ───────────────────────────────────

@_self_healing
def mark_child_pending(cursor, observation_id: int) -> None:
    """Sync-owned: child work waits (the pending-image scan, a child-create
    retry, a media download that must be retried). Never bumps the revision."""
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return
    if obs_id <= 0:
        return
    # A counter, not a flag: a push settles only the child work it read, so
    # a mark made while it runs survives its commit.
    cursor.execute(
        "UPDATE observations SET sync_child_pending = sync_child_pending + 1 WHERE id = ?", (obs_id,),
    )
    refresh_sync_status(cursor, obs_id)


@_self_healing
def hold_for_sync(cursor, observation_id: int) -> None:
    """Sync-owned: the row must be read again before it can count as clean."""
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return
    if obs_id <= 0:
        return
    cursor.execute("UPDATE observations SET sync_held = 1 WHERE id = ?", (obs_id,))
    refresh_sync_status(cursor, obs_id)


# ── Reviews ─────────────────────────────────────────────────────────────────

@_self_healing
def review_units(cursor, observation_id: int) -> set[str]:
    """The row's review units, by unit name (a review stored by a field
    name before the review rule, such as ``red_list_category``, reads as
    its unit, ``assessment``)."""
    cursor.execute(
        "SELECT unit FROM observation_sync_reviews WHERE observation_id = ?",
        (int(observation_id),),
    )
    return {_review_unit_name(row[0]) for row in cursor.fetchall()}


#: Review reasons that record a visibility narrowing's terminal state for
#: one edit (D0 §8, ``observation_save_push``): kept when a later review of
#: the same unit records other reasons, so the same edit is never narrowed
#: again automatically.
_NARROWING_REASON_PREFIXES = ("privacy_narrowing_", "intent:", "cloud_audience:")


def _kept_narrowing_reasons(cursor, observation_id: int, unit: str, reasons) -> list:
    new = list(reasons or [])
    if any(str(reason).startswith("privacy_narrowing_") for reason in new):
        return new  # a new narrowing outcome replaces the old one
    row = cursor.execute(
        "SELECT reasons FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?",
        (int(observation_id), unit),
    ).fetchone()
    try:
        old = json.loads(row[0]) if row and row[0] else []
    except (TypeError, ValueError):
        old = []
    if not isinstance(old, list) or not any(str(r).startswith("privacy_narrowing_") for r in old):
        return new
    kept = [r for r in old if str(r).startswith(_NARROWING_REASON_PREFIXES) and r not in new]
    return new + kept


#: The reason of the review an adoption link leaves until the user's
#: resolution of it is acknowledged.
ADOPTION_LINK_REASON = "adoption_link"


@_self_healing
def adoption_review_open(cursor, observation_id: int) -> bool:
    """Whether a resolution linked this row to its keyed copy and its
    acknowledgement has not ended the review yet: no automatic path (the
    gate's plan, preflight, the pull's apply, the push) touches the row."""
    cursor.execute(
        "SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? AND reasons LIKE ?",
        (int(observation_id), f"%{ADOPTION_LINK_REASON}%"),
    )
    return cursor.fetchone() is not None


@_self_healing
def record_review(cursor, observation_id: int, units, *, reasons=None, unread: bool = False) -> None:
    """Open (or keep open) a review of ``units``; an empty set means the
    whole row. A unit already under review keeps its review generation.
    ``unread``: no cloud value of it was read for a decision yet, so the
    ordinary push never sends around it (only a resolution ends it)."""
    names = sorted({_review_unit_name(unit) for unit in (units or ())} - {""}) or [WHOLE_ROW_REVIEW]
    now = _now()
    for unit in names:
        reasons_text = _value_text(_kept_narrowing_reasons(cursor, observation_id, unit, reasons)) \
            if reasons else None
        cursor.execute(
            "INSERT INTO observation_sync_reviews "
            "(observation_id, unit, review_generation, cloud_read, reasons, recorded_at) "
            "VALUES (?, ?, 1, ?, ?, ?) "
            # An adoption link's review stays unread, with its reason, until
            # the resolution's acknowledgement deletes it: no other reader
            # marks it read or replaces its reason.
            "ON CONFLICT(observation_id, unit) DO UPDATE SET "
            # An unread review stays unread (only a resolution ends it).
            "cloud_read = CASE WHEN observation_sync_reviews.cloud_read = 0 "
            "OR observation_sync_reviews.reasons LIKE '%" + ADOPTION_LINK_REASON + "%' "
            "THEN observation_sync_reviews.cloud_read ELSE excluded.cloud_read END, "
            "reasons = CASE WHEN observation_sync_reviews.reasons LIKE '%" + ADOPTION_LINK_REASON + "%' "
            "THEN observation_sync_reviews.reasons "
            "ELSE COALESCE(excluded.reasons, observation_sync_reviews.reasons) END, "
            "recorded_at = excluded.recorded_at",
            (int(observation_id), unit, 0 if unread else 1, reasons_text, now),
        )
    refresh_sync_status(cursor, int(observation_id))


@_self_healing
def clear_review(cursor, observation_id: int) -> None:
    """End the row's review: only a resolution or a converged classification."""
    cursor.execute("DELETE FROM observation_sync_reviews WHERE observation_id = ?", (int(observation_id),))
    refresh_sync_status(cursor, int(observation_id))


# ── Baselines ────────────────────────────────────────────────────────────────

@_self_healing
def load_baseline(cursor, cloud_id: str) -> str:
    """The baseline for ``cloud_id``: the one stored for the observation
    linked to it now (same observation, cloud id and link generation), or an
    unbound seed while no observation is linked to it."""
    cloud_value = str(cloud_id or "").strip()
    if not cloud_value:
        return ""
    if not _table_exists(cursor, "observations"):
        cursor.execute(
            "SELECT snapshot FROM observation_sync_baselines WHERE cloud_id = ? AND observation_id IS NULL",
            (cloud_value,),
        )
        row = cursor.fetchone()
        return str(row[0] or "") if row else ""
    cursor.execute(
        "SELECT b.snapshot, b.observation_id, b.link_generation, o.id, o.sync_link_generation "
        "FROM observation_sync_baselines b "
        "LEFT JOIN observations o ON o.cloud_id = b.cloud_id "
        "WHERE b.cloud_id = ? ORDER BY (o.id = b.observation_id) DESC, o.id LIMIT 1",
        (cloud_value,),
    )
    row = cursor.fetchone()
    if row is None:
        return ""
    snapshot, bound_id, generation, linked_id, linked_generation = row[0], row[1], row[2], row[3], row[4]
    if linked_id is None:
        return str(snapshot or "") if bound_id is None else ""
    if bound_id != linked_id or int(generation or 0) != int(linked_generation or 0):
        return ""
    return str(snapshot or "")


# ── The review rule (owner decision 2026-12-17) ──────────────────────────────
#
# No automatic path applies a value to, sends, or re-baselines a unit with an
# open review of any kind; only the user's acknowledged resolution ends a
# review. ``commit_sync_result`` (every local apply, baseline and settle of a
# sync), ``record_save_attempt`` (every save before it is sent) and the child
# write gate consult these helpers.

#: Sync field names whose review unit is not their own column's.
_FIELD_REVIEW_UNIT = {
    "visibility": "visibility", "taxon_identity": "identity", "selected_sporely_taxon_id": "identity",
    "region_id": "geography", "gps_altitude": "point", "gps_accuracy": "point",
    # The guess is no unit (D0 §1.4): a conflict of it is reviewed alone,
    # with the marker of an explicit guess.
    "species_guess": "species_guess", "species_guess_explicit": "species_guess",
}
_NOT_A_REVIEWED_FIELD = frozenset({"id", "row_version", "updated_at", "created_at", "user_id", "sync_key"})


def _has_create_marker(cursor, observation_id: int) -> bool:
    if not _table_exists(cursor, "observation_sync_create_markers"):
        return False
    cursor.execute("SELECT 1 FROM observation_sync_create_markers WHERE observation_id = ?", (int(observation_id),))
    return cursor.fetchone() is not None


def review_unit_of_field(name: str) -> str | None:
    """The review unit (intent-store name) a sync field belongs to."""
    field = str(name or "").strip()
    if not field or field in _NOT_A_REVIEWED_FIELD:
        return None
    if field in _FIELD_REVIEW_UNIT:
        return _FIELD_REVIEW_UNIT[field]
    if field.startswith("taxon_identity_"):
        return "identity"
    return _COLUMN_UNIT.get(field, field)


#: Review units that hold the observation's children (images, measurements).
CHILD_REVIEW_UNITS = frozenset({WHOLE_ROW_REVIEW, "images", "measurements"})


@_self_healing
def child_writes_reviewed(cursor, observation_id: int) -> bool:
    """Whether an open review holds this observation's children: no
    automatic path uploads, patches, deletes or applies any of them."""
    return bool(set(review_units(cursor, int(observation_id))) & CHILD_REVIEW_UNITS) \
        or adoption_review_open(cursor, int(observation_id))


def _review_unit_name(unit) -> str:
    """A review is recorded under its unit's name (a field name given for
    it, such as ``red_list_category``, names its unit, ``assessment``)."""
    name = str(unit or "").strip()
    if not name or name in {WHOLE_ROW_REVIEW, "images", "measurements", "spore_statistics"} or name in UNIT_COLUMNS:
        return name
    return review_unit_of_field(name) or name


def review_protects(review_units, field: str) -> bool:
    """Whether an open review of these units covers ``field``."""
    units = set(review_units or ())
    if not units:
        return False
    if WHOLE_ROW_REVIEW in units:
        return review_unit_of_field(field) is not None
    return review_unit_of_field(field) in units


def protected_baseline(snapshot: str, previous: str, review_units) -> str | None:
    """``snapshot`` with every reviewed field kept at its ``previous``
    baseline value; ``None`` (write nothing) when there is no previous
    baseline to keep them from, or the whole row is under review."""
    units = set(review_units or ())
    if not units:
        return snapshot
    if WHOLE_ROW_REVIEW in units or not str(previous or "").strip():
        return None
    try:
        new = json.loads(snapshot)
        old = json.loads(previous)
    except (TypeError, ValueError):
        return None
    new_obs, old_obs = new.get("observation"), old.get("observation")
    if not isinstance(new_obs, dict) or not isinstance(old_obs, dict):
        return None
    for field in set(new_obs) | set(old_obs):
        if review_protects(units, field):
            if field in old_obs:
                new_obs[field] = old_obs[field]
            else:
                new_obs.pop(field, None)
    if review_protects(units, "species_guess"):
        # The kept guess keeps its meaning: one that was a guess beside its
        # old name stays one beside the new (``species_guess_explicit``).
        old_guess = str(old_obs.get("species_guess") or "").strip()
        old_name = " ".join(str(old_obs.get(c) or "").strip() for c in ("genus", "species")).strip() \
            if str(old_obs.get("genus") or "").strip() and str(old_obs.get("species") or "").strip() else ""
        if old_guess and (old_obs.get("species_guess_explicit") or old_guess != old_name):
            new_obs["species_guess_explicit"] = True
        else:
            new_obs.pop("species_guess_explicit", None)
    if units & {"images", "measurements"}:
        # Reviewed media keep their baseline rows too (none, if none).
        for part in ("images", "measurements"):
            if part in old:
                new[part] = old[part]
            else:
                new.pop(part, None)
    return json.dumps(new, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


@_self_healing
def write_baseline(
    cursor, observation_id: int | None, cloud_id: str, snapshot: str, link_generation: int,
) -> None:
    """Store a baseline; only ``commit_sync_result`` (and seeding helpers,
    with ``observation_id`` None) call it."""
    text = str(snapshot or "").strip()
    cloud_value = str(cloud_id or "").strip()
    if observation_id is not None:
        cursor.execute(
            "DELETE FROM observation_sync_baselines WHERE observation_id = ? AND cloud_id <> ?",
            (int(observation_id), cloud_value),
        )
    if not text:
        cursor.execute("DELETE FROM observation_sync_baselines WHERE cloud_id = ?", (cloud_value,))
        return
    cursor.execute(
        "INSERT INTO observation_sync_baselines "
        "(cloud_id, observation_id, link_generation, revision, snapshot, stored_at, row_version) "
        "VALUES (?, ?, ?, 1, ?, ?, ?) "
        "ON CONFLICT(cloud_id) DO UPDATE SET observation_id = excluded.observation_id, "
        "link_generation = excluded.link_generation, "
        "revision = observation_sync_baselines.revision + 1, "
        "snapshot = excluded.snapshot, stored_at = excluded.stored_at, "
        "row_version = excluded.row_version",
        (cloud_value, None if observation_id is None else int(observation_id),
         int(link_generation), text, _now(), snapshot_row_version(text)),
    )


def snapshot_row_version(snapshot: str | None) -> int | None:
    """The cloud ``row_version`` a baseline snapshot records (D3), if any."""
    try:
        data = json.loads(str(snapshot or "").strip() or "{}")
    except (TypeError, ValueError):
        return None
    observation = data.get("observation") if isinstance(data, dict) else None
    value = observation.get("row_version") if isinstance(observation, dict) else None
    try:
        return int(value) if value is not None and not isinstance(value, bool) else None
    except (TypeError, ValueError):
        return None


@_self_healing
def baseline_row_version(cursor, observation_id: int) -> int | None:
    """The acknowledged ``row_version`` of the row's baseline (``None``: unknown)."""
    cursor.execute(
        "SELECT row_version FROM observation_sync_baselines WHERE observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    return int(row[0]) if row and row[0] is not None else None


# ── save_observation attempts (D3, D0 §7.2) ─────────────────────────────────

@_self_healing
def load_save_attempt(cursor, observation_id: int) -> dict | None:
    """The row's outstanding ``save_observation`` attempt, or ``None``."""
    cursor.execute(
        "SELECT attempt FROM observation_sync_baselines WHERE observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    if not row or not row[0]:
        return None
    try:
        attempt = json.loads(str(row[0]))
    except (TypeError, ValueError):
        # An unreadable record still proves an attempt may have been sent:
        # it is settled by its id if one can be found, else reviewed.
        return {"unreadable": True}
    return attempt if isinstance(attempt, dict) else {"unreadable": True}


@_self_healing
def store_save_attempt(cursor, observation_id: int, attempt: dict | None) -> bool:
    """Write (or with ``None`` clear) the row's attempt record; ``False``
    when the row has no baseline to carry it."""
    text = None if attempt is None else _value_text(attempt)
    cursor.execute(
        "UPDATE observation_sync_baselines SET attempt = ? WHERE observation_id = ?",
        (text, int(observation_id)),
    )
    return bool(cursor.rowcount)


@_self_healing
def create_attempt_carrier(cursor, observation_id: int, cloud_id: str, link_generation: int,
                           attempt: dict) -> None:
    """An empty baseline row for a linked observation that has none, so its
    attempt can be persisted (D3). ``load_baseline`` reads it as no
    baseline and its revision stays 0, as for a missing row."""
    cursor.execute(
        "INSERT INTO observation_sync_baselines "
        "(cloud_id, observation_id, link_generation, revision, snapshot, stored_at, attempt) "
        "VALUES (?, ?, ?, 0, '', ?, ?)",
        (str(cloud_id), int(observation_id), int(link_generation), _now(), _value_text(attempt)),
    )


@_self_healing
def observation_ids_with_attempts(cursor) -> list[int]:
    cursor.execute(
        "SELECT observation_id FROM observation_sync_baselines "
        "WHERE attempt IS NOT NULL AND observation_id IS NOT NULL ORDER BY observation_id"
    )
    return [int(row[0]) for row in cursor.fetchall()]


# ── Create markers (D3, D0 §10) ─────────────────────────────────────────────

CREATE_SENDING = "sending"      # the INSERT may have been sent; its outcome is unknown
CREATE_UNCERTAIN = "uncertain"  # looked up and not found: the user decides
CREATE_KEYED_COPY = "keyed_copy"  # a 23505: the INSERT did not run; a keyed copy exists


@_self_healing
def load_create_marker(cursor, observation_id: int) -> dict | None:
    """The row's create marker: ``{sync_key, link_generation, state,
    marker}``, or ``None``. An unreadable marker still proves an INSERT may
    have been sent: it is returned as ``marker = None`` (never re-INSERTed)."""
    cursor.execute(
        "SELECT sync_key, link_generation, state, marker FROM observation_sync_create_markers "
        "WHERE observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    try:
        marker = json.loads(str(row[3] or ""))
    except (TypeError, ValueError):
        marker = None
    return {
        "sync_key": str(row[0] or ""),
        "link_generation": int(row[1] or 0),
        "state": str(row[2] or CREATE_SENDING),
        "marker": marker if isinstance(marker, dict) else None,
    }


@_self_healing
def store_create_marker(cursor, observation_id: int, *, sync_key: str, link_generation: int,
                        marker: dict, state: str = CREATE_SENDING, replace_frozen_at: str | None = None) -> bool:
    """Persist the marker, guarded: only for a row that is still unlinked,
    under ``link_generation`` and with ``sync_key``, and only when no marker
    exists (``replace_frozen_at``: replace the one frozen at that time,
    by its own sender). ``False`` when refused (the caller must not send)."""
    cursor.execute(
        "SELECT cloud_id, sync_key, sync_link_generation FROM observations WHERE id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    if row is None or str(row[0] or "").strip() or str(row[1] or "") != str(sync_key) \
            or int(row[2] or 0) != int(link_generation):
        return False
    cursor.execute(
        "SELECT marker FROM observation_sync_create_markers WHERE observation_id = ?", (int(observation_id),),
    )
    existing = cursor.fetchone()
    if existing is not None:
        # Only the sender that froze it may replace it (its ``frozen_at``).
        try:
            frozen = json.loads(str(existing[0] or "")).get("frozen_at")
        except (TypeError, ValueError, AttributeError):
            frozen = None
        if replace_frozen_at is None or frozen != replace_frozen_at:
            return False
    cursor.execute(
        "INSERT OR REPLACE INTO observation_sync_create_markers "
        "(observation_id, sync_key, link_generation, state, marker, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        (int(observation_id), str(sync_key), int(link_generation), str(state), _value_text(marker), _now()),
    )
    return True


@_self_healing
def delete_stale_create_marker(cursor, observation_id: int) -> bool:
    """Delete the row's marker only when it no longer belongs to the row as
    stored now (another ``sync_key`` or link generation). ``False`` when it
    still does: the caller read the row before it changed, and the marker
    stays (a restored marker is never deleted by a stale push)."""
    cursor.execute(
        "SELECT o.sync_key, o.sync_link_generation, m.sync_key, m.link_generation "
        "FROM observation_sync_create_markers m JOIN observations o ON o.id = m.observation_id "
        "WHERE m.observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    if row is None:
        return True
    if str(row[0] or "") == str(row[2] or "") and int(row[1] or 0) == int(row[3] or 0):
        return False
    cursor.execute("DELETE FROM observation_sync_create_markers WHERE observation_id = ?", (int(observation_id),))
    return True


@_self_healing
def restore_create_marker(cursor, observation_id: int, record: dict) -> None:
    """Put back a marker (``load_create_marker``'s record) that a link ended,
    when that link is undone: bound to the row's current link generation,
    so the next push judges it again instead of sending a new INSERT."""
    cursor.execute("SELECT sync_link_generation FROM observations WHERE id = ?", (int(observation_id),))
    row = cursor.fetchone()
    if row is None:
        return
    generation = int(row[0] or 0)
    marker = dict(record.get("marker") or {})
    if marker:
        marker["link_generation"] = generation
    cursor.execute(
        "INSERT OR REPLACE INTO observation_sync_create_markers "
        "(observation_id, sync_key, link_generation, state, marker, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        (int(observation_id), str(record.get("sync_key") or ""), generation,
         str(record.get("state") or CREATE_SENDING), _value_text(marker) if marker else "", _now()),
    )


@_self_healing
def set_create_marker_state(cursor, observation_id: int, state: str) -> bool:
    cursor.execute(
        "UPDATE observation_sync_create_markers SET state = ? WHERE observation_id = ?",
        (str(state), int(observation_id)),
    )
    return bool(cursor.rowcount)


@_self_healing
def delete_create_marker(cursor, observation_id: int) -> None:
    cursor.execute(
        "DELETE FROM observation_sync_create_markers WHERE observation_id = ?", (int(observation_id),),
    )


@_self_healing
def create_uncertain_observation_ids(cursor) -> list[int]:
    """Unlinked rows whose create is uncertain (looked up, not found)."""
    cursor.execute(
        "SELECT m.observation_id FROM observation_sync_create_markers m "
        "JOIN observations o ON o.id = m.observation_id "
        "WHERE (m.state = ? OR (m.state = ? AND o.sync_error_code = 'create_uncertain')) "
        "AND (o.cloud_id IS NULL OR TRIM(o.cloud_id) = '') ORDER BY m.observation_id",
        (CREATE_UNCERTAIN, CREATE_KEYED_COPY),
    )
    return [int(row[0]) for row in cursor.fetchall()]


_SAVE_PAUSE_KEY = "save_budget_paused_until"


@_self_healing
def save_paused_until(cursor) -> str | None:
    """The owner-wide ``save_budget`` pause (D0 §3.4): no save before it."""
    cursor.execute("SELECT value FROM observation_sync_meta WHERE key = ?", (_SAVE_PAUSE_KEY,))
    row = cursor.fetchone()
    return str(row[0]) if row and row[0] else None


@_self_healing
def set_save_paused_until(cursor, until_iso: str | None) -> None:
    if until_iso:
        cursor.execute(
            "INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
            (_SAVE_PAUSE_KEY, str(until_iso)),
        )
    else:
        cursor.execute("DELETE FROM observation_sync_meta WHERE key = ?", (_SAVE_PAUSE_KEY,))


@_self_healing
def baseline_revision(cursor, observation_id: int) -> int:
    cursor.execute(
        "SELECT revision FROM observation_sync_baselines WHERE observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    return int(row[0]) if row else 0


# ── Unlink and reset ─────────────────────────────────────────────────────────

@_self_healing
def forget_cloud_binding(cursor, observation_id: int | None = None, *, status) -> int:
    """Unlink one row (or every row): a new link generation, and no link,
    intents, reviews, holds or baseline left from the old binding.

    ``status`` is the ``sync_status`` the unlinked rows get. Returns the
    number of observations changed.
    """
    where, params = ("WHERE id = ?", (int(observation_id),)) if observation_id is not None else ("", ())
    columns = _columns(cursor, "observations")
    clears = "".join(f", {name} = NULL" for name in (*_ERROR_COLUMNS, "synced_at") if name in columns)
    cursor.execute(
        "UPDATE observations SET cloud_id = NULL, sync_status = ?, "
        "sync_link_generation = sync_link_generation + 1, sync_held = 0, sync_child_pending = 0"
        f"{clears} {where}",
        (status, *params),
    )
    changed = max(0, cursor.rowcount or 0)
    if observation_id is None:
        _bump_binding_generation(cursor)
    for table in ("observation_sync_intents", "observation_sync_reviews", "observation_sync_baselines",
                  "observation_sync_create_markers"):
        if observation_id is None:
            cursor.execute(f"DELETE FROM {table}")
        else:
            cursor.execute(f"DELETE FROM {table} WHERE observation_id = ?", (int(observation_id),))
    return changed


# ── Shared selectors (push, pull and the UI) ─────────────────────────────────

@_self_healing
def select_observation_ids(cursor, state: str) -> list[int]:
    """Ids of observations in one separately selectable state.

    ``pending``: anything the push should look at (unlinked, or linked and
    pending). ``review``: waiting for the user's choice. ``child_pending``:
    media work waiting for a sync that sends media. ``blocked``: the quota
    block.
    """
    queries = {
        "pending": (
            "SELECT id FROM observations WHERE cloud_id IS NULL OR TRIM(cloud_id) = '' "
            "OR sync_status = 'dirty' ORDER BY date DESC, id DESC"
        ),
        "review": (
            "SELECT DISTINCT o.id FROM observations o JOIN observation_sync_reviews r "
            "ON r.observation_id = o.id ORDER BY o.date DESC, o.id DESC"
        ),
        "child_pending": (
            "SELECT id FROM observations WHERE sync_child_pending <> 0 "
            "AND cloud_id IS NOT NULL ORDER BY date DESC, id DESC"
        ),
        "blocked": "SELECT id FROM observations WHERE sync_status = 'blocked' ORDER BY date DESC, id DESC",
    }
    cursor.execute(queries[state])
    return [int(row[0]) for row in cursor.fetchall()]


@_self_healing
def record_local_unit_edit(cursor, observation_id: int, units) -> None:
    """Record a user edit of named units the caller already wrote (a single
    column setter); the intent holds the row's current value."""
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return
    names = [str(unit) for unit in (units or ()) if str(unit or "").strip()]
    if obs_id <= 0 or not names:
        return
    cursor.execute("SELECT * FROM observations WHERE id = ?", (obs_id,))
    row = cursor.fetchone()
    if row is None:
        return
    current = dict(zip([d[0] for d in cursor.description], row))
    edit_seq = _bump_edit_seq(cursor, obs_id)
    now = _now()
    for unit in names:
        context = {dep: _unit_value(current, dep) for dep in UNIT_DEPENDENCIES.get(unit, ())}
        cursor.execute(
            "INSERT INTO observation_sync_intents "
            "(observation_id, unit, intent_id, value, context, moves, created_at) "
            "VALUES (?, ?, ?, ?, ?, 0, ?) "
            "ON CONFLICT(observation_id, unit) DO UPDATE SET intent_id = excluded.intent_id, "
            "value = excluded.value, context = excluded.context, created_at = excluded.created_at",
            (obs_id, unit, edit_seq, _value_text(_unit_value(current, unit)), _value_text(context), now),
        )
        cursor.execute(
            "UPDATE observation_sync_reviews SET review_generation = review_generation + 1, "
            "cloud_read = 0 WHERE observation_id = ? AND unit = ?",
            (obs_id, unit),
        )
    _unblock_after_user_edit(cursor, obs_id)
    refresh_sync_status(cursor, obs_id)


@_self_healing
def linked_observation(cursor, cloud_id: str) -> tuple[int, int] | None:
    """``(observation id, link generation)`` of the row linked to ``cloud_id``."""
    if not _table_exists(cursor, "observations"):
        return None
    cursor.execute(
        "SELECT id, sync_link_generation FROM observations WHERE cloud_id = ? ORDER BY id LIMIT 1",
        (str(cloud_id or "").strip(),),
    )
    row = cursor.fetchone()
    return (int(row[0]), int(row[1] or 0)) if row else None


def record_child_edits_for_images(cursor, image_ids) -> None:
    """Record the user's edit of these images on their observations."""
    ids = sorted({int(i) for i in (image_ids or ()) if i is not None and int(i) > 0})
    if not ids:
        return
    placeholders = ",".join("?" for _ in ids)
    cursor.execute(
        f"SELECT DISTINCT observation_id FROM images WHERE id IN ({placeholders}) "
        "AND observation_id IS NOT NULL",
        ids,
    )
    for (observation_id,) in cursor.fetchall():
        record_local_child_edit(cursor, int(observation_id))


def record_child_edits_for_measurements(cursor, measurement_ids) -> None:
    """Record the user's edit of these measurements on their observations."""
    ids = sorted({int(i) for i in (measurement_ids or ()) if i is not None and int(i) > 0})
    if not ids:
        return
    placeholders = ",".join("?" for _ in ids)
    cursor.execute(
        f"SELECT DISTINCT image_id FROM spore_measurements WHERE id IN ({placeholders})",
        ids,
    )
    record_child_edits_for_images(cursor, [row[0] for row in cursor.fetchall() if row[0] is not None])


_BINDING_GENERATION_KEY = "binding_generation"


@_self_healing
def binding_generation(cursor) -> int:
    """The database-wide account binding generation: an account reset
    increments it, so a sync that started for the old account commits
    nothing afterwards (not even for rows read or created after the reset)."""
    cursor.execute("SELECT value FROM observation_sync_meta WHERE key = ?", (_BINDING_GENERATION_KEY,))
    row = cursor.fetchone()
    try:
        return int(row[0]) if row else 0
    except (TypeError, ValueError):
        return 0


def _bump_binding_generation(cursor) -> None:
    current = binding_generation(cursor)
    cursor.execute(
        "INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
        (_BINDING_GENERATION_KEY, str(current + 1)),
    )


# ── Child writes made by a sync ──────────────────────────────────────────────
# A sync that writes child rows (media materialization, image and measurement
# link stamps, adopted cloud image edits) does so under its observation's
# guard: ``child_writes_guarded`` sets it, and each sync-owned child writer
# checks it in its own transaction. A user edit, unlink or reset since the
# sync read the observation skips the child write; the next sync reads the
# row again (D0 §13.4, §13.7).

import contextvars as _contextvars

_CHILD_WRITE_GUARD: _contextvars.ContextVar[dict | None] = _contextvars.ContextVar(
    "observation_child_write_guard", default=None,
)


def set_child_write_guard(holder: dict | None):
    """Set the guard holder (``{"guard": <SyncGuard>}``); returns the token."""
    return _CHILD_WRITE_GUARD.set(holder)


def reset_child_write_guard(token) -> None:
    _CHILD_WRITE_GUARD.reset(token)


def child_write_allowed(cursor, observation_id) -> bool:
    """Whether a sync-owned write of this observation's children may land."""
    holder = _CHILD_WRITE_GUARD.get()
    guard = (holder or {}).get("guard")
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return True
    if guard is None or obs_id != int(getattr(guard, "observation_id", -1)):
        return True
    try:
        cursor.execute(
            "SELECT sync_edit_seq, cloud_id, sync_link_generation FROM observations WHERE id = ?",
            (obs_id,),
        )
    except sqlite3.OperationalError:
        return True
    row = cursor.fetchone()
    if row is None:
        return False
    cloud_id = str(row[1] or "").strip() or None
    return (
        int(row[0] or 0) == int(guard.edit_seq)
        and cloud_id == (str(guard.cloud_id).strip() if guard.cloud_id else None)
        and int(row[2] or 0) == int(guard.link_generation)
    )


def child_write_allowed_for_image(cursor, image_id) -> bool:
    try:
        cursor.execute("SELECT observation_id FROM images WHERE id = ?", (int(image_id),))
    except (sqlite3.OperationalError, TypeError, ValueError):
        return True
    row = cursor.fetchone()
    return True if row is None or row[0] is None else child_write_allowed(cursor, row[0])
