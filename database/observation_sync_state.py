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


# ── Schema and migration ─────────────────────────────────────────────────────

def ensure_observation_sync_state_schema(cursor) -> dict[str, int]:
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

    Returns counts of what moved.
    """
    counts = {"baselines": 0, "dropped_snapshots": 0, "held": 0, "reviews": 0}
    connection = getattr(cursor, "connection", None)
    if connection is not None and not connection.in_transaction:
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
    # S3 is one unit: on an existing profile the reviews rebuild, the child
    # baselines' backfill, the old resolution attempts' conversion and the
    # marker commit together. This startup migration is the only entry point
    # (owner decision 2026-12-22: a sync refuses to start on a database it
    # has not migrated, ``r2c_migrated``).
    with _savepoint(cursor, "s3_migration"):
        _ensure_s3_structure(cursor, has_observations, counts)
        if has_observations:
            _b2_backfill(cursor, counts)
            _s3_backfill(cursor, counts)
    # S4: the child operations, pending jobs and file installs (they
    # reference observations and images).
    if has_observations:
        with _savepoint(cursor, "s4_migration"):
            _ensure_s4_structure(cursor, counts)
    # R2c: per-row records (§10.5), each converted once.
    if has_observations:
        with _savepoint(cursor, "r2c_kept_local"):
            _ensure_kept_local(cursor, counts)
        with _savepoint(cursor, "r2c_removal_intents"):
            _ensure_removal_intents(cursor, counts)
        with _savepoint(cursor, "r2c_photo_signatures"):
            _ensure_photo_signatures(cursor, counts)
    return counts


#: The startup migration's markers a sync requires (owner decision
#: 2026-12-22: no sync on a database it has not migrated).
R2C_MARKERS = ("r2c_kept_local_rows", "r2c_removal_intents", "r2c_photo_media_signatures")


def sync_state_migrated(cursor) -> bool:
    """Whether the startup migration ran to its R2c markers on this database."""
    if not _table_exists(cursor, "observation_sync_meta"):
        return False
    found = cursor.execute(
        f"SELECT COUNT(*) FROM observation_sync_meta WHERE key IN ({', '.join('?' for _ in R2C_MARKERS)})",
        R2C_MARKERS).fetchone()[0]
    return int(found) == len(R2C_MARKERS)


def _b2_backfill(cursor, counts: dict) -> None:
    cursor.execute("SELECT value FROM observation_sync_meta WHERE key = ?", (_MIGRATION_MARKER,))
    if cursor.fetchone() is not None:
        return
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
                "(observation_id, unit, cloud_read, reasons, recorded_at) "
                "VALUES (?, ?, 1, ?, ?)",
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


# ── S3: review ids, per-row child units, child baselines ────────────────────
#
# Desktop sync executor redesign §10.1 (schema approved 2026-12-18).
#
# - ``observation_sync_reviews`` is keyed by a non-reusable ``review_id``
#   (``AUTOINCREMENT``: ``sqlite_sequence`` never hands an id out twice, even
#   after the row is deleted). Re-recording a review with a new reason, a
#   flipped read bit or a new local value deletes and inserts it, so it gets
#   a new id; re-keying a child unit at link installation keeps the id.
# - A review unit may name one child row: ``photo:<cloud id>``,
#   ``photo:local:<local id>``, ``measurement:<cloud id>``,
#   ``measurement:local:<local id>``. The collective ``images`` and
#   ``measurements`` units stay valid as locks on every row of their kind.
# - ``child_sync_baselines`` holds one baseline per linked photo and
#   measurement, written one row at a time (``write_child_baseline``, by the
#   committer: an acknowledged write, an applied or inserted cloud row, a
#   classified read; R2a). The observation snapshot stores no child arrays;
#   ``load_baseline`` shows the rows here as its ``images`` and
#   ``measurements`` (a read-only view). Unbound seeds (no observation) keep
#   their arrays inline.

S3_MIGRATION_MARKER = "s3_review_ids_child_baselines"
#: Snapshot part -> child kind.
CHILD_PARTS = {"images": "photo", "measurements": "measurement"}
#: Key an earlier branch build stored in the observation snapshot (stripped).
CHILD_PARTS_KEY = "child_parts"
CHILD_UNIT_PREFIXES = ("photo:", "measurement:")

_REVIEWS_TABLE_SQL = """
    CREATE TABLE {name} (
        review_id      INTEGER PRIMARY KEY AUTOINCREMENT,
        observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
        unit           TEXT    NOT NULL,
        cloud_read     INTEGER NOT NULL DEFAULT 1 CHECK (cloud_read IN (0, 1)),
        reasons        TEXT,
        recorded_at    TEXT    NOT NULL,
        decided_rows   TEXT,
        UNIQUE (observation_id, unit)
    )
"""


def photo_unit(cloud_id=None, *, local_id=None) -> str:
    """The review unit of one photo: by its cloud id, else its local id."""
    cloud = str(cloud_id or "").strip()
    return f"photo:{cloud}" if cloud else f"photo:local:{int(local_id)}"


def measurement_unit(cloud_id=None, *, local_id=None) -> str:
    """The review unit of one measurement: by its cloud id, else its local id."""
    cloud = str(cloud_id or "").strip()
    return f"measurement:{cloud}" if cloud else f"measurement:local:{int(local_id)}"


def is_child_unit(unit) -> bool:
    """Whether ``unit`` names one child row (not a collective lock)."""
    return str(unit or "").startswith(CHILD_UNIT_PREFIXES)


def _savepoint(cursor, name: str):
    """A savepoint around a multi-statement schema change: all or nothing,
    whether or not the caller already holds a transaction."""
    import contextlib

    @contextlib.contextmanager
    def scope():
        cursor.execute(f"SAVEPOINT {name}")
        try:
            yield
        except BaseException:
            cursor.execute(f"ROLLBACK TO {name}")
            cursor.execute(f"RELEASE {name}")
            raise
        cursor.execute(f"RELEASE {name}")
    return scope()


def _ensure_s3_structure(cursor, has_observations: bool, counts: dict) -> bool:
    """The S3 tables and triggers; ``True`` when an existing reviews table
    was rebuilt (an existing profile: the caller runs the S3 backfill in the
    same savepoint)."""
    rebuilt = False
    if not _table_exists(cursor, "observation_sync_reviews"):
        cursor.execute(_REVIEWS_TABLE_SQL.format(name="observation_sync_reviews"))
        legacy_snapshots = _table_exists(cursor, "settings") and cursor.execute(
            "SELECT 1 FROM settings WHERE key LIKE ? LIMIT 1", (f"{LEGACY_SNAPSHOT_SETTING_PREFIX}%",)).fetchone()
        if not legacy_snapshots and (not _table_exists(cursor, "observation_sync_baselines") or not cursor.execute(
                "SELECT 1 FROM observation_sync_baselines LIMIT 1").fetchone()):
            # A new store: nothing of an older build to migrate, and every
            # attempt it will hold is this build's (never downgraded later).
            cursor.execute(
                "INSERT OR IGNORE INTO observation_sync_meta (key, value) VALUES (?, ?)",
                (S3_MIGRATION_MARKER, _value_text({"at": _now(), "new_store": True})),
            )
    elif "review_id" not in _columns(cursor, "observation_sync_reviews"):
        rebuilt = True
        cursor.execute(_REVIEWS_TABLE_SQL.format(name="observation_sync_reviews_s3"))
        total = cursor.execute("SELECT COUNT(*) FROM observation_sync_reviews").fetchone()[0]
        if has_observations:
            # Each copied review gets a new id, in (observation, unit)
            # order; a review of an observation that no longer exists
            # (left by a connection without foreign keys) is dropped.
            cursor.execute(
                "INSERT INTO observation_sync_reviews_s3 "
                "(observation_id, unit, cloud_read, reasons, recorded_at) "
                "SELECT r.observation_id, r.unit, "
                "CASE WHEN r.cloud_read = 0 THEN 0 ELSE 1 END, r.reasons, "
                "COALESCE(NULLIF(TRIM(r.recorded_at), ''), ?) "
                "FROM observation_sync_reviews r "
                "WHERE EXISTS (SELECT 1 FROM observations o WHERE o.id = r.observation_id) "
                "ORDER BY r.observation_id, r.unit",
                (_now(),),
            )
        copied = cursor.execute("SELECT COUNT(*) FROM observation_sync_reviews_s3").fetchone()[0]
        counts["reviews_rekeyed"] = int(copied)
        counts["reviews_dropped_orphans"] = int(total) - int(copied)
        cursor.execute("DROP TABLE observation_sync_reviews")
        cursor.execute("ALTER TABLE observation_sync_reviews_s3 RENAME TO observation_sync_reviews")
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_observation_sync_reviews_observation "
        "ON observation_sync_reviews(observation_id)"
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS child_sync_baselines (
            kind            TEXT    NOT NULL CHECK (kind IN ('photo', 'measurement')),
            cloud_id        TEXT    NOT NULL,
            observation_id  INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
            link_generation INTEGER NOT NULL,
            local_id        INTEGER,
            row_version     INTEGER,
            snapshot        TEXT    NOT NULL,
            stored_at       TEXT    NOT NULL,
            PRIMARY KEY (kind, cloud_id)
        )
        """
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_child_sync_baselines_observation "
        "ON child_sync_baselines(observation_id)"
    )
    _ensure_child_rekey_triggers(cursor)
    return rebuilt


def _child_key_sql(kind: str, row: str) -> str:
    return (f"(CASE WHEN TRIM(COALESCE({row}.cloud_id, '')) <> '' "
            f"THEN '{kind}:' || TRIM({row}.cloud_id) ELSE '{kind}:local:' || {row}.id END)")


_REKEY_TRIGGER_SQL = """
    CREATE TRIGGER IF NOT EXISTS {name}
    AFTER UPDATE OF {columns} ON {table}
    WHEN {src} IS NOT {dest} OR ({src_owner}) IS NOT ({dest_owner})
    BEGIN
        -- Both keys already reviewed (rare: a local-only and a cloud-only
        -- review of the two halves of a pair): one review remains, at the
        -- new key, unread if either was, under a new id (a decision shown
        -- for either half can no longer end it). Nothing ends.
        UPDATE sqlite_sequence SET seq = seq + 1
         WHERE name = 'observation_sync_reviews'
           AND ({dest_owner}) IS NOT NULL
           AND EXISTS (SELECT 1 FROM observation_sync_reviews WHERE observation_id = ({src_owner}) AND unit = {src})
           AND EXISTS (SELECT 1 FROM observation_sync_reviews WHERE observation_id = ({dest_owner}) AND unit = {dest});
        UPDATE observation_sync_reviews
           SET review_id = (SELECT seq FROM sqlite_sequence WHERE name = 'observation_sync_reviews'),
               cloud_read = MIN(cloud_read, (SELECT r.cloud_read FROM observation_sync_reviews r
                                              WHERE r.observation_id = ({src_owner}) AND r.unit = {src}))
         WHERE observation_id = ({dest_owner}) AND unit = {dest}
           AND EXISTS (SELECT 1 FROM observation_sync_reviews WHERE observation_id = ({src_owner}) AND unit = {src});
        DELETE FROM observation_sync_reviews
         WHERE observation_id = ({src_owner}) AND unit = {src}
           AND ({dest_owner}) IS NOT NULL
           AND EXISTS (SELECT 1 FROM observation_sync_reviews WHERE observation_id = ({dest_owner}) AND unit = {dest});
        -- Otherwise the review moves to the new key and owner, keeping its id.
        -- With no new owner (the row left every observation) it stays where
        -- it is: still open, never ended by a link change.
        UPDATE observation_sync_reviews
           SET observation_id = ({dest_owner}), unit = {dest}
         WHERE observation_id = ({src_owner}) AND unit = {src}
           AND ({dest_owner}) IS NOT NULL;
    END
"""


def _ensure_child_rekey_triggers(cursor) -> None:
    """A child review follows its row, in the statement that changes the
    row's link or owner: ``photo:local:<id>`` becomes ``photo:<cloud id>``
    when the link is installed (the review keeps its id), back when it is
    removed, ``photo:<A>`` becomes ``photo:<B>`` on a relink, and the review
    moves with a photo (or a measurement's photo) to another observation. One
    place for every writer of a link; no writer needs to know."""
    image_columns = _columns(cursor, "images")
    if {"cloud_id", "observation_id"} <= image_columns:
        cursor.execute(_REKEY_TRIGGER_SQL.format(
            name="sync_review_follows_photo_v1", table="images", columns="cloud_id, observation_id",
            src=_child_key_sql("photo", "OLD"), dest=_child_key_sql("photo", "NEW"),
            src_owner="OLD.observation_id", dest_owner="NEW.observation_id",
        ))
    if {"cloud_id", "image_id"} <= _columns(cursor, "spore_measurements") and "observation_id" in image_columns:
        cursor.execute(_REKEY_TRIGGER_SQL.format(
            name="sync_review_follows_measurement_v1", table="spore_measurements", columns="cloud_id, image_id",
            src=_child_key_sql("measurement", "OLD"), dest=_child_key_sql("measurement", "NEW"),
            src_owner="SELECT observation_id FROM images WHERE id = OLD.image_id",
            dest_owner="SELECT observation_id FROM images WHERE id = NEW.image_id",
        ))
    # A photo moved to another observation moves its measurements' reviews.
    if {"cloud_id", "observation_id"} <= image_columns and "image_id" in _columns(cursor, "spore_measurements"):
        cursor.execute(
            """
            CREATE TRIGGER IF NOT EXISTS sync_review_follows_photo_measurements_v1
            AFTER UPDATE OF observation_id ON images
            WHEN OLD.observation_id IS NOT NEW.observation_id AND NEW.observation_id IS NOT NULL
            BEGIN
                -- (A review of the same key already at the destination: this
                -- one stays where it is, still open; nothing ends.)
                UPDATE OR IGNORE observation_sync_reviews
                   SET observation_id = NEW.observation_id
                 WHERE observation_id = OLD.observation_id
                   AND unit IN (SELECT CASE WHEN TRIM(COALESCE(m.cloud_id, '')) <> ''
                                       THEN 'measurement:' || TRIM(m.cloud_id)
                                       ELSE 'measurement:local:' || m.id END
                                  FROM spore_measurements m WHERE m.image_id = NEW.id)
                   AND NOT EXISTS (SELECT 1 FROM observation_sync_reviews d
                                    WHERE d.observation_id = NEW.observation_id
                                      AND d.unit = observation_sync_reviews.unit);
            END
            """
        )


def _s3_backfill(cursor, counts: dict) -> None:
    """Once: move the child arrays of every bound baseline into
    ``child_sync_baselines``, and turn an outstanding resolution attempt of
    the old build into an automatic one (its reviews stay open and the user
    decides again; its stored unit names never become authority over the
    new review ids).

    The baseline's ``revision`` is not advanced: the document it holds is
    the same (``load_baseline`` returns it unchanged), and an outstanding
    attempt is guarded by that revision. A child row claimed by two bound
    snapshots (a photo moved between observations, never re-baselined), or
    twice by one, has no single owner: it gets no baseline (the next sync
    classifies it afresh); every other row of those snapshots keeps its own.
    The arrays then leave the observation baselines."""
    cursor.execute("SELECT value FROM observation_sync_meta WHERE key = ?", (S3_MIGRATION_MARKER,))
    if cursor.fetchone() is not None:
        return
    for key in ("child_baselines", "child_elements_skipped", "child_conflicts", "resolution_attempts_rewritten"):
        counts.setdefault(key, 0)
    rows = cursor.execute(
        "SELECT b.cloud_id, b.observation_id, b.link_generation, b.snapshot, b.attempt "
        "FROM observation_sync_baselines b JOIN observations o ON o.id = b.observation_id "
        "ORDER BY b.observation_id"
    ).fetchall()
    documents = {}
    owners: dict[tuple[str, str], set[int]] = {}
    for cloud_id, observation_id, _generation, snapshot, _attempt in rows:
        try:
            data = json.loads(str(snapshot or "").strip() or "null")
        except (TypeError, ValueError):
            data = None
        if isinstance(data, dict) and any(isinstance(data.get(part), list) for part in CHILD_PARTS):
            documents[cloud_id] = data
            for part, kind in CHILD_PARTS.items():
                elements = data.get(part)
                seen: set[str] = set()
                for element in elements if isinstance(elements, list) else ():
                    child = str((element or {}).get("id") or "").strip() if isinstance(element, dict) else ""
                    if not child:
                        continue
                    if child in seen:
                        # The same row twice in one snapshot: which value is
                        # the baseline is unknown: the row gets none.
                        owners.setdefault((kind, child), set()).add(-int(observation_id))
                    seen.add(child)
                    owners.setdefault((kind, child), set()).add(int(observation_id))
    # Only a disputed row is left without a baseline; its siblings keep theirs.
    contested = {identity for identity, ids in owners.items() if len(ids) > 1}
    counts["child_conflicts"] += len(contested)
    for cloud_id, observation_id, generation, _snapshot, attempt in rows:
        data = documents.get(cloud_id)
        if data is not None:
            stored, skipped = _backfill_child_rows(cursor, int(observation_id), int(generation or 0), data,
                                                   contested=contested)
            counts["child_baselines"] += stored
            counts["child_elements_skipped"] += skipped
            # (A contested row has no single baseline: the next sync
            # classifies it afresh.)
            cursor.execute("UPDATE observation_sync_baselines SET snapshot = ? WHERE cloud_id = ?",
                           (_without_child_parts(json.dumps(data)), cloud_id))
        if attempt:
            try:
                record = json.loads(str(attempt))
            except (TypeError, ValueError):
                record = None
            if isinstance(record, dict) and (record.get("explicit_resolution") or "shown_reviews" in record):
                # Settled as automatic: the send's request and receipt
                # evidence stay; the resolution's own effects (its media
                # decisions, its child settle) go.
                record["explicit_resolution"] = False
                for name in ("shown_reviews", "resolution_snapshot", "settle_children", "guess_choice"):
                    record.pop(name, None)
                cursor.execute(
                    "UPDATE observation_sync_baselines SET attempt = ? WHERE cloud_id = ?",
                    (_value_text(record), cloud_id),
                )
                counts["resolution_attempts_rewritten"] += 1
    cursor.execute(
        "INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
        (S3_MIGRATION_MARKER, _value_text({"at": _now(), **counts})),
    )


def _backfill_child_rows(cursor, observation_id: int, link_generation: int, data: dict, *,
                         contested: set = frozenset()) -> tuple[int, int]:
    """The S3 migration of an older build's inline child arrays: one
    baseline per child row (no bound local row and no child version: both
    unknown before D6). Returns the rows stored and the elements skipped
    (no cloud ``id``)."""
    stored = skipped = 0
    now = _now()
    cursor.execute("DELETE FROM child_sync_baselines WHERE observation_id = ?", (int(observation_id),))
    for part, kind in CHILD_PARTS.items():
        elements = data.get(part)
        for element in elements if isinstance(elements, list) else ():
            cloud_id = str((element or {}).get("id") or "").strip() if isinstance(element, dict) else ""
            if not cloud_id:
                skipped += 1
                continue
            if (kind, cloud_id) in contested:
                continue
            cursor.execute(
                "INSERT OR REPLACE INTO child_sync_baselines "
                "(kind, cloud_id, observation_id, link_generation, local_id, row_version, snapshot, stored_at) "
                "VALUES (?, ?, ?, ?, NULL, NULL, ?, ?)",
                (kind, cloud_id, int(observation_id), int(link_generation), _value_text(element), now),
            )
            stored += 1
    return stored, skipped


def _int_or_zero(value) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _assemble_child_parts(cursor, observation_id: int, link_generation: int, text: str) -> str:
    """The stored observation snapshot with the observation's per-row child
    baselines (``child_sync_baselines``, the only store of them) as its
    child arrays: a read-only view for the readers of a snapshot document."""
    try:
        document = json.loads(text)
    except (TypeError, ValueError):
        return text
    if not isinstance(document, dict):
        return text
    document.pop(CHILD_PARTS_KEY, None)
    for part, kind in CHILD_PARTS.items():
        rows = [json.loads(row[0]) for row in cursor.execute(
            "SELECT snapshot FROM child_sync_baselines "
            "WHERE observation_id = ? AND link_generation = ? AND kind = ?",
            (int(observation_id), int(link_generation), kind),
        ).fetchall()]
        # The order the snapshot builder writes (``_cloud_observation_snapshot``).
        if part == "images":
            rows.sort(key=lambda row: (_int_or_zero(row.get("sort_order")), str(row.get("id") or "")))
        else:
            rows.sort(key=lambda row: (str(row.get("image_id") or ""), str(row.get("id") or "")))
        document[part] = rows
    return json.dumps(document, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def child_baselines(cursor, observation_id: int, kind: str) -> dict[str, dict]:
    """The row's acknowledged child baselines of one kind, by cloud id (none
    once the row is unlinked or relinked)."""
    rows = cursor.execute(
        "SELECT c.cloud_id, c.snapshot FROM child_sync_baselines c "
        "JOIN observations o ON o.id = c.observation_id AND o.sync_link_generation = c.link_generation "
        "JOIN observation_sync_baselines b ON b.observation_id = o.id AND b.cloud_id = o.cloud_id "
        "AND b.link_generation = c.link_generation "
        "WHERE c.observation_id = ? AND c.kind = ?",
        (int(observation_id), str(kind)),
    ).fetchall()
    result = {}
    for cloud_id, snapshot in rows:
        try:
            value = json.loads(snapshot)
        except (TypeError, ValueError):
            continue
        if isinstance(value, dict):
            result[str(cloud_id)] = value
    return result


# ── S4: child operations, pending jobs, file installs ───────────────────────
#
# Desktop sync executor redesign §10.2 (approved 2026-12-18). R4 (approved
# 2026-12-20) removed the resolution token table: a resolution is a local
# rebase and writes nothing to the cloud.
#
# - ``observation_sync_child_ops``: at most one outstanding cloud write per
#   child row (§2 "operation record"), persisted in the authorization
#   transaction before the write is sent and consumed only by the commit that
#   acknowledges or abandons it. A writer of that row refuses to start while
#   one is outstanding.
# - ``observation_sync_pending_jobs``: automatic work that is owed (§2
#   "pending job"), written by the committer in the transaction that makes it
#   owed and deleted only by the acknowledgement of its output for the
#   current input digest. Owed by default: the migration records the
#   disclosure-relevant jobs of every linked observation with a measured
#   microscope photo.
# - ``sync_pending_file_installs``: a staged local file replacement (V2).

S4_MIGRATION_MARKER = "s4_child_ops_pending_jobs"
CHILD_OP_KINDS = ("photo", "measurement")
CHILD_OPS = ("create", "patch", "tombstone", "delete", "attach_bytes")
CHILD_OP_AUTHORITIES = ("automatic", "converge", "delete_intent")
CHILD_OP_STATES = ("authorized", "sending", "uncertain")
JOB_KINDS = ("mosaic", "spore_summary", "statistics", "anchors", "exif", "cover_keys", "repair")
#: Jobs whose pending state holds a widening of the observation (V8).
DISCLOSURE_JOBS = frozenset({"mosaic", "spore_summary", "repair"})
#: Jobs a measurement write or insert makes owed (their inputs changed).
MEASUREMENT_JOBS = ("mosaic", "spore_summary")

_S4_TABLES_SQL = (
    """
    CREATE TABLE IF NOT EXISTS observation_sync_child_ops (
        op_id                INTEGER PRIMARY KEY AUTOINCREMENT,
        observation_id       INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
        kind                 TEXT    NOT NULL CHECK (kind IN ('photo', 'measurement')),
        unit_key             TEXT    NOT NULL,
        op                   TEXT    NOT NULL CHECK (op IN ('create', 'patch', 'tombstone', 'delete',
                                                            'attach_bytes')),
        authority            TEXT    NOT NULL CHECK (authority IN ('automatic', 'converge', 'delete_intent')),
        link_generation      INTEGER NOT NULL,
        account              TEXT    NOT NULL,
        expected_row_version INTEGER,
        sync_key             TEXT,
        sent                 TEXT    NOT NULL,
        before               TEXT    NOT NULL,
        delivery             INTEGER NOT NULL DEFAULT 0,
        state                TEXT    NOT NULL CHECK (state IN ('authorized', 'sending', 'uncertain')),
        created_at           TEXT    NOT NULL,
        sent_at              TEXT,
        UNIQUE (kind, unit_key)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_observation_sync_child_ops_observation "
    "ON observation_sync_child_ops(observation_id)",
    """
    CREATE TABLE IF NOT EXISTS observation_sync_pending_jobs (
        observation_id  INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
        job             TEXT    NOT NULL CHECK (job IN ('mosaic', 'spore_summary', 'statistics',
                                                        'anchors', 'exif', 'cover_keys', 'repair')),
        account         TEXT,
        cloud_id        TEXT,
        link_generation INTEGER NOT NULL,
        input_digest    TEXT,
        disclosure      INTEGER NOT NULL DEFAULT 0 CHECK (disclosure IN (0, 1)),
        reason          TEXT,
        recorded_at     TEXT    NOT NULL,
        PRIMARY KEY (observation_id, job)
    )
    """,
)
_FILE_INSTALLS_SQL = """
    CREATE TABLE IF NOT EXISTS sync_pending_file_installs (
        install_id   INTEGER PRIMARY KEY AUTOINCREMENT,
        image_id     INTEGER NOT NULL REFERENCES images(id) ON DELETE CASCADE,
        reason       TEXT    NOT NULL CHECK (reason IN ('materialize', 'exif_rewrite')),
        old_path     TEXT    NOT NULL,
        old_size     INTEGER,
        old_mtime_ns INTEGER,
        old_sha256   TEXT,
        new_path     TEXT    NOT NULL,
        created_at   TEXT    NOT NULL
    )
"""


def _ensure_s4_structure(cursor, counts: dict) -> None:
    """The S4 tables, and once, the owed
    disclosure jobs of every linked observation with a measured microscope
    photo (§10.2 backfill: owed by default, inputs unknown)."""
    for statement in _S4_TABLES_SQL:
        cursor.execute(statement)
    if _table_exists(cursor, "images"):
        cursor.execute(_FILE_INSTALLS_SQL)
    if cursor.execute("SELECT 1 FROM observation_sync_meta WHERE key = ?", (S4_MIGRATION_MARKER,)).fetchone():
        return
    owed = 0
    columns = _columns(cursor, "observations")
    if ({"cloud_id", "sync_link_generation"} <= columns and _table_exists(cursor, "images")
            and _table_exists(cursor, "spore_measurements")
            and {"observation_id", "image_type"} <= _columns(cursor, "images")):
        # The account is not known to this database (the binding lives in
        # the app's profile settings): the debt is bound to the cloud
        # observation and the link generation, which an account reset moves;
        # the job runner records the account it acts for.
        account = None
        rows = cursor.execute(
            "SELECT o.id, o.cloud_id, o.sync_link_generation FROM observations o "
            "WHERE TRIM(COALESCE(o.cloud_id, '')) <> '' AND EXISTS ("
            "SELECT 1 FROM images i JOIN spore_measurements m ON m.image_id = i.id "
            "WHERE i.observation_id = o.id AND i.image_type = 'microscope') ORDER BY o.id"
        ).fetchall()
        now = _now()
        for observation_id, cloud_id, generation in rows:
            for job in ("mosaic", "spore_summary"):
                cursor.execute(
                    "INSERT OR IGNORE INTO observation_sync_pending_jobs "
                    "(observation_id, job, account, cloud_id, link_generation, input_digest, disclosure, "
                    "reason, recorded_at) VALUES (?, ?, ?, ?, ?, NULL, 1, 'migration', ?)",
                    (int(observation_id), job, account, str(cloud_id).strip(), int(generation or 0), now),
                )
                owed += max(0, cursor.rowcount or 0)
    counts["pending_jobs_owed"] = owed
    cursor.execute(
        "INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
        (S4_MIGRATION_MARKER, _value_text({"at": _now(), "pending_jobs_owed": owed})),
    )


# ── R2c: "keep only on this device", one record per local row ──────────────
#
# Redesign §10.5 (a), owner decision 2026-12-22 B. The record lives with the
# local row (a move, an unlink of its observation or an account reset leave
# it; deleting the row deletes it); a later choice for the row, or a link
# installed on it, ends it. Observation baselines keep only the cloud side
# of the accepted asymmetry.

R2C_KEPT_MARKER = R2C_MARKERS[0]
#: kind -> (table, key column, row table, accepted-asymmetry key)
KEPT_LOCAL_TABLES = {
    "photo": ("sync_kept_local_photos", "image_id", "images", "local_only_images"),
    "measurement": ("sync_kept_local_measurements", "measurement_id", "spore_measurements",
                    "local_only_measurements"),
}
_KEPT_LOCAL_SQL = (
    """
    CREATE TABLE IF NOT EXISTS sync_kept_local_photos (
        image_id    INTEGER PRIMARY KEY REFERENCES images(id) ON DELETE CASCADE,
        entry       TEXT    NOT NULL,
        recorded_at TEXT    NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS sync_kept_local_measurements (
        measurement_id INTEGER PRIMARY KEY REFERENCES spore_measurements(id) ON DELETE CASCADE,
        entry          TEXT    NOT NULL,
        recorded_at    TEXT    NOT NULL
    )
    """,
)


def _ensure_kept_local(cursor, counts: dict) -> None:
    """The keep-only tables, and once, the keep-only entries of every
    observation baseline moved into them (a row that is gone or linked has
    none; an id named twice keeps the newest choice). The baselines' revision
    is not advanced: the keep set they describe is the same."""
    if not (_table_exists(cursor, "images") and _table_exists(cursor, "spore_measurements")):
        return
    for statement in _KEPT_LOCAL_SQL:
        cursor.execute(statement)
    for kind, (table, column, row_table, _key) in KEPT_LOCAL_TABLES.items():
        if "cloud_id" in _columns(cursor, row_table):
            # A link installed on a kept row ends its mark, whichever writer
            # installs it (R2c round 1 item 12).
            cursor.execute(
                f"CREATE TRIGGER IF NOT EXISTS sync_kept_local_{kind}_ends_on_link "
                f"AFTER UPDATE OF cloud_id ON {row_table} "
                f"WHEN TRIM(COALESCE(NEW.cloud_id, '')) <> '' "
                f"BEGIN DELETE FROM {table} WHERE {column} = NEW.id; END")
    if cursor.execute("SELECT 1 FROM observation_sync_meta WHERE key = ?",
                                     (R2C_KEPT_MARKER,)).fetchone():
        return
    moved: set[tuple[str, int]] = set()
    rows = cursor.execute(
        "SELECT cloud_id, snapshot FROM observation_sync_baselines WHERE snapshot LIKE '%local_only_%'"
    ).fetchall() if _table_exists(cursor, "observation_sync_baselines") else []
    for cloud_id, text in rows:
        try:
            data = json.loads(str(text or "null"))
        except (TypeError, ValueError):
            continue
        asymmetry = data.get("accepted_asymmetry") if isinstance(data, dict) else None
        if not isinstance(asymmetry, dict):
            continue
        for kind, (table, column, row_table, key) in KEPT_LOCAL_TABLES.items():
            for entry in asymmetry.pop(key, None) or []:
                local_id = _int_or_zero((entry or {}).get("local_id")) if isinstance(entry, dict) else 0
                if local_id <= 0 or not _unlinked_row(cursor, row_table, local_id):
                    continue
                existing = cursor.execute(f"SELECT recorded_at FROM {table} WHERE {column} = ?",
                                          (local_id,)).fetchone()
                accepted_at = str(entry.get("accepted_at") or "").strip() or _now()
                if existing is not None and str(existing[0] or "") >= accepted_at:
                    continue
                cursor.execute(f"INSERT OR REPLACE INTO {table} ({column}, entry, recorded_at) VALUES (?, ?, ?)",
                               (local_id, _value_text(entry), accepted_at))
                moved.add((kind, local_id))
        if any(asymmetry.get(key) for key in asymmetry):
            data["accepted_asymmetry"] = asymmetry
        else:
            data.pop("accepted_asymmetry", None)
        cursor.execute("UPDATE observation_sync_baselines SET snapshot = ? WHERE cloud_id = ?",
                       (_value_text(data), cloud_id))
    counts["kept_local_rows"] = len(moved)
    cursor.execute("INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
                   (R2C_KEPT_MARKER, _value_text({"at": _now(), "kept_local_rows": len(moved)})))


def _unlinked_row(cursor, table: str, local_id: int) -> bool:
    link = "TRIM(COALESCE(cloud_id, '')) = ''" if "cloud_id" in _columns(cursor, table) else "1"
    return cursor.execute(f"SELECT 1 FROM {table} WHERE id = ? AND {link}", (int(local_id),)).fetchone() is not None


# ── R2c: whose intent a queued photo removal carries (§10.5 (b)) ───────────

R2C_REMOVAL_INTENT_MARKER = R2C_MARKERS[1]
REMOVAL_INTENTS = ("local", "observed", "unknown")
#: A ``deleted_storage_path`` that is a local file path (a local deletion and
#: a move store the file path; only the observed-removal writer stores a cloud
#: storage key).
_LOCAL_PATH_SQL = (
    "(deleted_storage_path = COALESCE(filepath, '') OR deleted_storage_path = COALESCE(original_filepath, '') "
    "OR deleted_storage_path LIKE '/%' OR deleted_storage_path LIKE '\\%' OR deleted_storage_path LIKE '_:%')"
)


def _ensure_removal_intents(cursor, counts: dict) -> None:
    """The ``intent`` column of the photo-removal queue and, once, every
    existing record's intent from its shape (an older build wrote none):
    a local image id or a local file path: ``local``; a cloud storage key:
    ``observed``; no path at all: ``unknown`` (a cloud-copy removal, a
    file-less moved photo and an observed removal of a row without a storage
    key look alike). Only ``local`` removals are ever sent: an ``observed``
    or ``unknown`` record still pending is completed (owner decision
    2026-12-22: a removal of unknown origin is never sent)."""
    if not _table_exists(cursor, "image_tombstones"):
        return
    if "intent" not in _columns(cursor, "image_tombstones"):
        cursor.execute("ALTER TABLE image_tombstones ADD COLUMN intent TEXT NOT NULL DEFAULT 'unknown' "
                       "CHECK (intent IN ('local', 'observed', 'unknown'))")
    if cursor.execute("SELECT 1 FROM observation_sync_meta WHERE key = ?",
                      (R2C_REMOVAL_INTENT_MARKER,)).fetchone():
        return
    cursor.execute(
        "UPDATE image_tombstones SET intent = CASE "
        "WHEN local_image_id IS NOT NULL THEN 'local' "
        "WHEN TRIM(COALESCE(deleted_storage_path, '')) = '' THEN 'unknown' "
        f"WHEN {_LOCAL_PATH_SQL} THEN 'local' "
        "ELSE 'observed' END")
    retained = 0
    if _table_exists(cursor, "images") and "cloud_id" in _columns(cursor, "images"):
        # A record of unknown origin whose cloud row a local photo still
        # holds (a "delete cloud copy" an older build queued): never sent, so
        # the photo stays in the cloud and must read as uploaded, not deleted.
        cursor.execute("DELETE FROM image_tombstones WHERE intent = 'unknown' AND deleted_cloud_id IN "
                       "(SELECT cloud_id FROM images WHERE TRIM(COALESCE(cloud_id, '')) <> '')")
        retained = max(0, cursor.rowcount or 0)
    cursor.execute("UPDATE image_tombstones SET delete_synced_at = COALESCE(deleted_at, ?) "
                   "WHERE intent <> 'local' AND delete_synced_at IS NULL", (_now(),))
    completed = max(0, cursor.rowcount or 0)
    counts["removals_retained_dropped"] = retained
    tally = {intent: int(cursor.execute("SELECT COUNT(*) FROM image_tombstones WHERE intent = ?",
                                        (intent,)).fetchone()[0]) for intent in REMOVAL_INTENTS}
    counts["removals_completed"] = completed
    cursor.execute("INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
                   (R2C_REMOVAL_INTENT_MARKER, _value_text({"at": _now(), **tally, "completed": completed,
                                                            "retained_dropped": retained})))


# ── R2c: the local media signature per photo (§10.5 (c)) ───────────────────

R2C_SIGNATURE_MARKER = R2C_MARKERS[2]
#: The settings key prefix of the observation-wide signature it replaces.
LEGACY_MEDIA_SIGNATURE_PREFIX = "sporely_cloud_local_media_sig_obs_"
_PHOTO_SIGNATURES_SQL = (
    """
    CREATE TABLE IF NOT EXISTS sync_photo_media_signatures (
        image_id       INTEGER PRIMARY KEY,
        observation_id INTEGER NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
        entry          TEXT    NOT NULL,
        stored_at      TEXT    NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_sync_photo_media_signatures_observation "
    "ON sync_photo_media_signatures(observation_id)",
)


def _ensure_photo_signatures(cursor, counts: dict) -> None:
    """The per-photo signature table and, once, every observation's stored
    signature split into per-photo entries (each measurement entry with the
    photo it names; a photo named by two observations' signatures keeps the
    entry of the observation it belongs to now); the settings go."""
    for statement in _PHOTO_SIGNATURES_SQL:
        cursor.execute(statement)
    if cursor.execute("SELECT 1 FROM observation_sync_meta WHERE key = ?",
                                     (R2C_SIGNATURE_MARKER,)).fetchone():
        return
    split = 0
    if _table_exists(cursor, "settings"):
        rows = cursor.execute("SELECT key, value FROM settings WHERE key LIKE ? ORDER BY key",
                              (f"{LEGACY_MEDIA_SIGNATURE_PREFIX}%",)).fetchall()
        for key, value in rows:
            observation_id = _int_or_zero(str(key)[len(LEGACY_MEDIA_SIGNATURE_PREFIX):])
            exists = observation_id > 0 and cursor.execute(
                "SELECT 1 FROM observations WHERE id = ?", (observation_id,)).fetchone() is not None
            if exists and str(value or "").strip():
                split += store_photo_media_signatures(cursor, observation_id, str(value), replace=False)
            cursor.execute("DELETE FROM settings WHERE key = ?", (key,))
    counts["photo_media_signatures"] = split
    cursor.execute("INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
                   (R2C_SIGNATURE_MARKER, _value_text({"at": _now(), "photo_media_signatures": split})))


def _signature_entries(signature: str) -> dict[int, dict]:
    try:
        payload = json.loads(str(signature or "").strip() or "null")
    except (TypeError, ValueError):
        return {}
    if not isinstance(payload, dict):
        return {}
    measurements: dict[int, list] = {}
    for entry in payload.get("measurements") or []:
        if isinstance(entry, dict):
            measurements.setdefault(_int_or_zero(entry.get("image_id")), []).append(entry)
    head = {key: value for key, value in payload.items() if key not in ("images", "measurements")}
    result = {}
    for image in payload.get("images") or []:
        image_id = _int_or_zero(image.get("id")) if isinstance(image, dict) else 0
        if image_id > 0:
            result[image_id] = {**head, "image": image, "measurements": measurements.get(image_id, [])}
    return result


def store_photo_media_signatures(cursor, observation_id: int, signature: str, *,
                                 replace: bool = True) -> int:
    """Acknowledge every photo of ``signature`` (an observation's media
    signature payload) under ``observation_id``, one entry per photo: only
    when the signature is equivalent to what is acknowledged (a normalization)
    and by the conversion. An entry of this observation's for a photo the
    payload no longer holds goes. ``replace=False``: a photo's entry under
    another observation is kept unless the photo belongs to this one now (the
    conversion). Returns the entries stored."""
    entries = _signature_entries(signature)
    stored = 0
    for image_id, entry in entries.items():
        if not replace:
            holder = cursor.execute("SELECT observation_id FROM sync_photo_media_signatures WHERE image_id = ?",
                                    (image_id,)).fetchone()
            owner = cursor.execute("SELECT observation_id FROM images WHERE id = ?", (image_id,)).fetchone() \
                if _table_exists(cursor, "images") else None
            if holder is not None and not (owner and _int_or_zero(owner[0]) == int(observation_id)):
                continue
        entry = _keep_acknowledged_digest(cursor, image_id, entry)
        cursor.execute("INSERT OR REPLACE INTO sync_photo_media_signatures (image_id, observation_id, entry, "
                       "stored_at) VALUES (?, ?, ?, ?)", (image_id, int(observation_id), _value_text(entry), _now()))
        stored += 1
    kept = sorted(entries)
    cursor.execute("DELETE FROM sync_photo_media_signatures WHERE observation_id = ?"
                   + (f" AND image_id NOT IN ({','.join('?' for _ in kept)})" if kept else ""),
                   (int(observation_id), *kept))
    return stored


def _keep_acknowledged_digest(cursor, image_id: int, entry: dict) -> dict:
    """A re-stored entry keeps the file digest acknowledged with the same
    file (path, size and time unchanged): the digest is byte evidence that a
    stat-only signature does not carry (R2b)."""
    previous = cursor.execute("SELECT entry FROM sync_photo_media_signatures WHERE image_id = ?",
                              (int(image_id),)).fetchone()
    if previous is None:
        return entry
    try:
        old_file = ((json.loads(str(previous[0])) or {}).get("image") or {}).get("filepath") or {}
    except ValueError:
        return entry
    new_file = (entry.get("image") or {}).get("filepath")
    if not isinstance(new_file, dict) or not old_file.get("sha256") or new_file.get("sha256"):
        return entry
    if any(old_file.get(key) != new_file.get(key) for key in ("path", "size", "mtime_ns")):
        return entry
    image = dict(entry.get("image") or {})
    image["filepath"] = {**new_file, "sha256": old_file["sha256"]}
    return {**entry, "image": image}


def store_photo_media_entry(cursor, observation_id: int, image_id: int, entry: dict) -> None:
    """Acknowledge one photo's media entry under ``observation_id`` (the
    outcome of that photo's own work, R2b), and drop this observation's
    entries of photos it no longer holds."""
    cursor.execute("INSERT OR REPLACE INTO sync_photo_media_signatures (image_id, observation_id, entry, stored_at) "
                   "VALUES (?, ?, ?, ?)", (int(image_id), int(observation_id), _value_text(entry), _now()))
    cursor.execute("DELETE FROM sync_photo_media_signatures WHERE observation_id = ? AND image_id NOT IN "
                   "(SELECT id FROM images WHERE observation_id = ?)", (int(observation_id), int(observation_id)))


def photo_media_entry(cursor, image_id: int) -> dict | None:
    """The photo's acknowledged entry, wherever it was acknowledged."""
    row = cursor.execute("SELECT entry FROM sync_photo_media_signatures WHERE image_id = ?",
                         (int(image_id),)).fetchone()
    return json.loads(str(row[0])) if row else None


def photo_media_signature_entries(cursor, observation_id: int) -> list[dict]:
    """The entries acknowledged under ``observation_id`` of the photos it
    holds now, by photo id (a removed or moved photo's entry is no longer
    the observation's: its removal is its own operation)."""
    return [json.loads(str(text)) for (text,) in cursor.execute(
        "SELECT s.entry FROM sync_photo_media_signatures s WHERE s.observation_id = ? AND EXISTS "
        "(SELECT 1 FROM images i WHERE i.id = s.image_id AND i.observation_id = s.observation_id) "
        "ORDER BY s.image_id", (int(observation_id),)).fetchall()]


def photo_media_signature_files(cursor, image_ids) -> dict[int, dict]:
    """Each photo's acknowledged file signature (its ``filepath`` stat
    entry), wherever it was acknowledged."""
    ids = sorted({int(value) for value in image_ids or ()})
    if not ids:
        return {}
    result = {}
    for image_id, text in cursor.execute(
            f"SELECT image_id, entry FROM sync_photo_media_signatures WHERE image_id IN ({','.join('?' for _ in ids)})",
            ids).fetchall():
        image = (json.loads(str(text)) or {}).get("image") or {}
        if isinstance(image.get("filepath"), dict):
            result[int(image_id)] = dict(image["filepath"])
    return result


def forget_photo_media_signatures(cursor, observation_id: int | None = None, image_ids=None) -> None:
    """Forget acknowledged entries: an observation's, or the named photos'."""
    if image_ids is not None:
        ids = sorted({int(value) for value in image_ids})
        if ids:
            cursor.execute(f"DELETE FROM sync_photo_media_signatures WHERE image_id IN "
                           f"({','.join('?' for _ in ids)})", ids)
        return
    cursor.execute("DELETE FROM sync_photo_media_signatures WHERE observation_id = ?", (int(observation_id),))


def kept_local_entries(cursor) -> dict[str, list[dict]]:
    """The keep-only records of unlinked local rows, as accepted-asymmetry
    entries (``local_only_images`` / ``local_only_measurements``)."""
    result: dict[str, list[dict]] = {}
    for _kind, (table, column, row_table, key) in KEPT_LOCAL_TABLES.items():
        link = ("TRIM(COALESCE(r.cloud_id, '')) = ''" if "cloud_id" in _columns(cursor, row_table) else "1")
        entries = []
        for local_id, text in cursor.execute(
                f"SELECT k.{column}, k.entry FROM {table} k JOIN {row_table} r ON r.id = k.{column} "
                f"WHERE {link} ORDER BY k.{column}").fetchall():
            try:
                entry = json.loads(str(text or "null"))
            except (TypeError, ValueError):
                entry = None
            entry = dict(entry) if isinstance(entry, dict) else {}
            entry["local_id"] = int(local_id)
            entries.append(entry)
        result[key] = entries
    return result


def record_kept_local(cursor, kind: str, local_id: int, entry: dict) -> None:
    """Record the user's "keep only on this device" for one local row."""
    table, column, _row_table, _key = KEPT_LOCAL_TABLES[kind]
    cursor.execute(f"INSERT OR REPLACE INTO {table} ({column}, entry, recorded_at) VALUES (?, ?, ?)",
                   (int(local_id), _value_text(dict(entry or {})), _now()))


def withdraw_kept_local(cursor, kind: str, local_id: int) -> None:
    """End a row's "keep only on this device" (a later choice for it)."""
    table, column, _row_table, _key = KEPT_LOCAL_TABLES[kind]
    cursor.execute(f"DELETE FROM {table} WHERE {column} = ?", (int(local_id),))


def load_child_op(cursor, kind: str, unit_key: str) -> dict | None:
    """The outstanding operation of one child row, or ``None``."""
    cursor.execute(
        "SELECT op_id, observation_id, kind, unit_key, op, authority, link_generation, account, "
        "expected_row_version, sync_key, sent, before, delivery, state, created_at, sent_at "
        "FROM observation_sync_child_ops WHERE kind = ? AND unit_key = ?",
        (str(kind), str(unit_key)),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    names = ("op_id", "observation_id", "kind", "unit_key", "op", "authority", "link_generation",
             "account", "expected_row_version", "sync_key", "sent", "before", "delivery", "state", "created_at",
             "sent_at")
    record = dict(zip(names, row))
    for name in ("sent", "before"):
        try:
            record[name] = json.loads(record[name] or "{}")
        except (TypeError, ValueError):
            record[name] = {}
    return record


def observation_child_ops(cursor, observation_id: int) -> list[dict]:
    """Every outstanding child operation of an observation (unit keys)."""
    cursor.execute(
        "SELECT kind, unit_key FROM observation_sync_child_ops WHERE observation_id = ? ORDER BY op_id",
        (int(observation_id),),
    )
    return [load_child_op(cursor, kind, unit) for kind, unit in cursor.fetchall()]


def insert_child_op(cursor, *, observation_id: int, kind: str, unit_key: str, op: str, authority: str,
                    link_generation: int, account: str, expected_row_version: int | None, sent: dict, before: dict,
                    sync_key: str | None = None, state: str = "sending") -> int:
    """Persist a child operation (only ``child_writer.authorize_child``, in
    its authorization transaction). Raises ``sqlite3.IntegrityError`` when
    the row already has one outstanding. A create starts ``authorized``
    (not sent yet) and turns ``sending`` in its own commit just before its
    one request, so a crash before that commit proves it was never sent.
    ``account``: the signed-in account it is sent for; only that account
    delivers or settles it."""
    if state not in CHILD_OP_STATES:
        raise ValueError(f"unknown child operation state {state!r}")
    if not str(account or "").strip():
        raise ValueError("a child operation names its account")
    cursor.execute(
        "INSERT INTO observation_sync_child_ops "
        "(observation_id, kind, unit_key, op, authority, link_generation, account, "
        "expected_row_version, sync_key, sent, before, delivery, state, created_at, sent_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)",
        (int(observation_id), str(kind), str(unit_key), str(op), str(authority),
         int(link_generation), str(account).strip(), None if expected_row_version is None else int(expected_row_version),
         sync_key, _value_text(sent or {}), _value_text(before or {}), str(state), _now(),
         _now() if state == "sending" else None),
    )
    return int(cursor.lastrowid)


def delete_child_op(cursor, op_id: int) -> bool:
    cursor.execute("DELETE FROM observation_sync_child_ops WHERE op_id = ?", (int(op_id),))
    return (cursor.rowcount or 0) > 0


def set_child_op_state(cursor, op_id: int, state: str, *, delivery_increment: bool = False) -> bool:
    """Move an operation's state; turning ``sending`` stamps ``sent_at``,
    the time its latest delivery may have left (a request of it can still
    commit until the in-flight bound has passed since then)."""
    cursor.execute(
        "UPDATE observation_sync_child_ops SET state = ?, delivery = delivery + ?, "
        "sent_at = CASE WHEN ? = 'sending' THEN ? ELSE sent_at END WHERE op_id = ?",
        (str(state), 1 if delivery_increment else 0, str(state), _now(), int(op_id)),
    )
    return (cursor.rowcount or 0) > 0


def write_child_baseline(cursor, *, kind: str, cloud_id: str, observation_id: int, link_generation: int,
                         local_id: int | None, row_version: int | None, snapshot: dict) -> None:
    """One child row's acknowledged baseline (the committer only): the
    others of the observation are left as they are."""
    cursor.execute(
        "INSERT OR REPLACE INTO child_sync_baselines "
        "(kind, cloud_id, observation_id, link_generation, local_id, row_version, snapshot, stored_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (str(kind), str(cloud_id), int(observation_id), int(link_generation),
         None if local_id is None else int(local_id),
         int(row_version) if isinstance(row_version, int) and not isinstance(row_version, bool) else None,
         _value_text(snapshot), _now()),
    )


def child_baseline_row(cursor, observation_id: int, kind: str, cloud_id: str) -> tuple[dict, int | None] | None:
    """``(snapshot, row_version)`` of one child row's acknowledged baseline
    under the observation's current link, or ``None``."""
    row = cursor.execute(
        "SELECT c.snapshot, c.row_version FROM child_sync_baselines c "
        "JOIN observations o ON o.id = c.observation_id AND o.sync_link_generation = c.link_generation "
        "WHERE c.observation_id = ? AND c.kind = ? AND c.cloud_id = ?",
        (int(observation_id), str(kind), str(cloud_id)),
    ).fetchone()
    if row is None:
        return None
    try:
        snapshot = json.loads(row[0])
    except (TypeError, ValueError):
        return None
    return (snapshot if isinstance(snapshot, dict) else {}), (int(row[1]) if row[1] is not None else None)


# Pending jobs ---------------------------------------------------------------

def pending_jobs(cursor, observation_id: int) -> dict[str, dict]:
    """The observation's pending jobs, by kind."""
    rows = cursor.execute(
        "SELECT job, account, cloud_id, link_generation, input_digest, disclosure, reason, recorded_at "
        "FROM observation_sync_pending_jobs WHERE observation_id = ?",
        (int(observation_id),),
    ).fetchall()
    names = ("job", "account", "cloud_id", "link_generation", "input_digest", "disclosure", "reason",
             "recorded_at")
    return {str(row[0]): dict(zip(names, row)) for row in rows}


def disclosure_jobs_pending(cursor, observation_id: int) -> list[str]:
    """Pending jobs that hold a widening of the observation (V8)."""
    rows = cursor.execute(
        "SELECT job FROM observation_sync_pending_jobs WHERE observation_id = ? AND disclosure = 1 ORDER BY job",
        (int(observation_id),),
    ).fetchall()
    return [str(row[0]) for row in rows]


def record_pending_job(cursor, observation_id: int, job: str, *, reason: str,
                       input_digest: str | None = None) -> None:
    """Record ``job`` as owed for the observation's current binding (the
    committer, in the transaction that makes it owed). An existing record
    keeps its kind and takes the newer inputs (``None``: unknown, owed)."""
    if job not in JOB_KINDS:
        raise ValueError(f"unknown job {job!r}")
    row = cursor.execute(
        "SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?", (int(observation_id),),
    ).fetchone()
    if row is None:
        return
    cursor.execute(
        "INSERT INTO observation_sync_pending_jobs "
        "(observation_id, job, account, cloud_id, link_generation, input_digest, disclosure, reason, recorded_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(observation_id, job) DO UPDATE SET account = excluded.account, "
        "cloud_id = excluded.cloud_id, link_generation = excluded.link_generation, "
        "input_digest = excluded.input_digest, reason = excluded.reason, recorded_at = excluded.recorded_at",
        (int(observation_id), job, None, (str(row[0] or "").strip() or None),
         int(row[1] or 0), input_digest, 1 if job in DISCLOSURE_JOBS else 0, str(reason), _now()),
    )


def acknowledge_pending_job(cursor, observation_id: int, job: str, *, input_digest: str,
                            cloud_id: str, link_generation: int) -> bool:
    """End a pending job whose output was acknowledged for ``input_digest``
    on this target; ``False`` (kept) when its inputs moved on meanwhile (a
    newer record with another digest, or inputs unknown again: ``NULL``) or
    the target differs. The job runner records the digest it computes from
    before it acknowledges."""
    cursor.execute(
        "DELETE FROM observation_sync_pending_jobs WHERE observation_id = ? AND job = ? "
        "AND cloud_id = ? AND link_generation = ? AND input_digest = ?",
        (int(observation_id), str(job), str(cloud_id), int(link_generation), str(input_digest)),
    )
    return (cursor.rowcount or 0) > 0


def rebind_pending_jobs(cursor, observation_id: int, cloud_id: str, link_generation: int) -> None:
    """A link installed (first link or relink): every pending job of the
    row is owed to the new target with unknown inputs, and the
    disclosure-relevant jobs are recorded as owed when the row has a
    measured microscope photo (owed by default, §2)."""
    cursor.execute(
        "UPDATE observation_sync_pending_jobs SET account = ?, cloud_id = ?, link_generation = ?, "
        "input_digest = NULL WHERE observation_id = ?",
        (None, str(cloud_id), int(link_generation), int(observation_id)),
    )
    try:
        measured = cursor.execute(
            "SELECT 1 FROM images i JOIN spore_measurements m ON m.image_id = i.id "
            "WHERE i.observation_id = ? AND i.image_type = 'microscope' LIMIT 1",
            (int(observation_id),),
        ).fetchone()
    except sqlite3.OperationalError:
        measured = None
    if measured:
        for job in ("mosaic", "spore_summary"):
            cursor.execute(
                "INSERT OR IGNORE INTO observation_sync_pending_jobs "
                "(observation_id, job, account, cloud_id, link_generation, input_digest, disclosure, reason, "
                "recorded_at) VALUES (?, ?, ?, ?, ?, NULL, 1, 'link', ?)",
                (int(observation_id), job, None, str(cloud_id), int(link_generation), _now()),
            )


# ── Derived status ───────────────────────────────────────────────────────────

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
    "WHERE b.observation_id = observations.id AND b.attempt IS NOT NULL) "
    "OR EXISTS (SELECT 1 FROM observation_sync_child_ops c WHERE c.observation_id = observations.id))"
)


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
        reissue_covering_reviews(cursor, obs_id, unit)
        if shown and _shown_is_stale(unit, shown, before) and (
                str(before.get("cloud_id") or "").strip() or _has_create_marker(cursor, obs_id)):
            # (Only a row with a cloud copy: a never-uploaded row has no
            # cloud value for an editor to have been stale against.)
            # Written from a value the row no longer holds (an editor left
            # open across a pull): under review, not read, so no dialog
            # opened before can resolve it (intent spec §2).
            # (An open review of the unit was re-recorded unread above.)
            cursor.execute(
                "INSERT OR IGNORE INTO observation_sync_reviews "
                "(observation_id, unit, cloud_read, reasons, recorded_at) VALUES (?, ?, 0, ?, ?)",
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
    reissue_child_reviews(cursor, obs_id)
    _unblock_after_user_edit(cursor, obs_id)
    refresh_sync_status(cursor, obs_id)


# ── Sync-owned markers (never a user edit) ───────────────────────────────────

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


def adoption_review_open(cursor, observation_id: int) -> bool:
    """Whether a resolution linked this row to its keyed copy and its
    acknowledgement has not ended the review yet: no automatic path (the
    gate's plan, preflight, the pull's apply, the push) touches the row."""
    cursor.execute(
        "SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? AND reasons LIKE ?",
        (int(observation_id), f"%{ADOPTION_LINK_REASON}%"),
    )
    return cursor.fetchone() is not None


def record_review(cursor, observation_id: int, units, *, reasons=None, unread: bool = False) -> None:
    """Open (or keep open) a review of ``units``; an empty set means the
    whole row. A unit already under review keeps its review id while its
    reasons and read bit stay the same; a change of either re-records it
    under a new id (a decision shown before can no longer end it).
    ``unread``: no cloud value of it was read for a decision yet, so the
    ordinary push never sends around it (only a resolution ends it)."""
    names = sorted({_review_unit_name(unit) for unit in (units or ())} - {""}) or [WHOLE_ROW_REVIEW]
    now = _now()
    _take_write_lock(cursor)
    for unit in names:
        reasons_text = _value_text(_kept_narrowing_reasons(cursor, observation_id, unit, reasons)) \
            if reasons else None
        row = cursor.execute(
            "SELECT cloud_read, reasons FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?",
            (int(observation_id), unit),
        ).fetchone()
        if row is None:
            cursor.execute(
                "INSERT INTO observation_sync_reviews "
                "(observation_id, unit, cloud_read, reasons, recorded_at) VALUES (?, ?, ?, ?, ?)",
                (int(observation_id), unit, 0 if unread else 1, reasons_text, now),
            )
            continue
        old_read, old_reasons = int(row[0] or 0), row[1]
        if ADOPTION_LINK_REASON in str(old_reasons or ""):
            # An adoption link's review stays unread, with its reason, until
            # the resolution's acknowledgement deletes it: no other reader
            # marks it read or replaces its reason.
            new_read, new_reasons = old_read, old_reasons
        else:
            # An unread review stays unread (only a resolution ends it).
            new_read = old_read if old_read == 0 else (0 if unread else 1)
            new_reasons = reasons_text if reasons_text is not None else old_reasons
            if reasons and not _without_narrowing(list(reasons)):
                # Only a narrowing receipt: recorded beside the review's
                # reasons, on the same review (V8).
                new_reasons = _value_text(_without_narrowing(old_reasons or "[]")
                                          + _narrowing_only(reasons_text))
        if new_read == old_read and _without_narrowing(new_reasons) == _without_narrowing(old_reasons):
            # Unchanged, or only a narrowing outcome recorded on it: the same
            # review (a narrowing leaves review ids unchanged, V8).
            cursor.execute(
                "UPDATE observation_sync_reviews SET reasons = ?, recorded_at = ? "
                "WHERE observation_id = ? AND unit = ?",
                (new_reasons, now, int(observation_id), unit),
            )
        else:
            reissue_review(cursor, int(observation_id), unit, cloud_read=new_read, reasons=new_reasons,
                           recorded_at=now)
    refresh_sync_status(cursor, int(observation_id))


_KEEP = object()


def reissue_review(cursor, observation_id: int, unit: str, *, cloud_read=_KEEP, reasons=_KEEP,
                   recorded_at=_KEEP) -> bool:
    """Re-record an open review under a new id (its read bit, reasons or the
    local value it is about changed). ``False`` when there is none."""
    row = cursor.execute(
        "SELECT cloud_read, reasons, recorded_at, decided_rows FROM observation_sync_reviews "
        "WHERE observation_id = ? AND unit = ?",
        (int(observation_id), str(unit)),
    ).fetchone()
    if row is None:
        return False
    cursor.execute(
        "DELETE FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?",
        (int(observation_id), str(unit)),
    )
    cursor.execute(
        "INSERT INTO observation_sync_reviews "
        "(observation_id, unit, cloud_read, reasons, recorded_at, decided_rows) VALUES (?, ?, ?, ?, ?, ?)",
        (int(observation_id), str(unit),
         int(row[0] or 0) if cloud_read is _KEEP else int(cloud_read),
         row[1] if reasons is _KEEP else reasons,
         (row[2] or _now()) if recorded_at is _KEEP else recorded_at,
         row[3]),
    )
    return True


def review_ids(cursor, observation_id: int) -> dict[str, int]:
    """The row's open reviews: stored unit name -> review id."""
    rows = cursor.execute(
        "SELECT unit, review_id FROM observation_sync_reviews WHERE observation_id = ?",
        (int(observation_id),),
    ).fetchall()
    return {str(row[0]): int(row[1]) for row in rows}


def _take_write_lock(cursor) -> None:
    """Hold SQLite's write lock from here to the caller's commit, so a review
    read below cannot be changed by another connection before it is
    rewritten (a write statement starts the write transaction even when it
    changes no row)."""
    cursor.execute("UPDATE observation_sync_reviews SET unit = unit WHERE 0")


def _without_narrowing(reasons) -> list:
    try:
        values = json.loads(reasons) if isinstance(reasons, str) else list(reasons or [])
    except (TypeError, ValueError):
        return [reasons]
    if not isinstance(values, list):
        return [values]
    return [r for r in values if not str(r).startswith(_NARROWING_REASON_PREFIXES)]


def _narrowing_only(reasons) -> list:
    try:
        values = json.loads(reasons) if isinstance(reasons, str) else list(reasons or [])
    except (TypeError, ValueError):
        return []
    return [r for r in values if str(r).startswith(_NARROWING_REASON_PREFIXES)] if isinstance(values, list) else []


def reissue_covering_reviews(cursor, observation_id: int, unit: str) -> None:
    """A local value of ``unit`` changed: every review that covers it (the
    unit itself under its name, a field alias or one of its columns, ``*``)
    is re-recorded unread under a new id."""
    columns = set(UNIT_COLUMNS.get(unit, ()))
    for stored in list(review_ids(cursor, observation_id)):
        if stored == WHOLE_ROW_REVIEW or stored in columns or _review_unit_name(stored) == unit:
            reissue_review(cursor, observation_id, stored, cloud_read=0)


def reissue_child_reviews(cursor, observation_id: int) -> None:
    """A child row of the observation changed locally: every review that
    covers a child (``*``, the collective units, per-row units) is
    re-recorded unread under a new id."""
    for stored in list(review_ids(cursor, observation_id)):
        if stored in CHILD_REVIEW_UNITS or is_child_unit(stored):
            reissue_review(cursor, observation_id, stored, cloud_read=0)


def clear_review(cursor, observation_id: int) -> None:
    """End the row's review: only a resolution or a converged classification."""
    cursor.execute("DELETE FROM observation_sync_reviews WHERE observation_id = ?", (int(observation_id),))
    refresh_sync_status(cursor, int(observation_id))


# ── Baselines ────────────────────────────────────────────────────────────────

def kept_local_ids(cursor, kind: str) -> set[int]:
    """The local photo (or measurement) ids the user chose to keep only on
    this device, read in the caller's transaction: the rows' own records
    (§10.5 (a)), wherever the row is now. A linked row is not kept."""
    table, column, row_table, _key = KEPT_LOCAL_TABLES[kind]
    if not _table_exists(cursor, table):
        return set()
    link = "TRIM(COALESCE(r.cloud_id, '')) = ''" if "cloud_id" in _columns(cursor, row_table) else "1"
    return {int(row[0]) for row in cursor.execute(
        f"SELECT k.{column} FROM {table} k JOIN {row_table} r ON r.id = k.{column} WHERE {link}").fetchall()}


def kept_cloud_ids(cursor, cloud_id: str, kind: str) -> set[str]:
    """The cloud photo (or measurement) ids the user chose to keep only in
    the cloud (never downloaded here), read in the caller's transaction."""
    asymmetry = _accepted_asymmetry(cursor, cloud_id)
    key = "cloud_only_images" if kind == "photo" else "cloud_only_measurements"
    return {str(entry.get("cloud_id")).strip() for entry in asymmetry.get(key) or []
            if isinstance(entry, dict) and str(entry.get("cloud_id") or "").strip()}


def _accepted_asymmetry(cursor, cloud_id: str) -> dict:
    if not _table_exists(cursor, "observation_sync_baselines"):
        return {}
    cursor.execute("SELECT snapshot FROM observation_sync_baselines WHERE cloud_id = ?", (str(cloud_id or ""),))
    row = cursor.fetchone()
    try:
        document = json.loads(str(row[0] or "null")) if row else None
    except (TypeError, ValueError):
        return {}
    asymmetry = document.get("accepted_asymmetry") if isinstance(document, dict) else None
    return asymmetry if isinstance(asymmetry, dict) else {}


def kept_only_here(cursor, kind: str, local_id: int) -> bool:
    return int(local_id) in kept_local_ids(cursor, kind)


def load_baseline(cursor, cloud_id: str) -> str:
    """The baseline for ``cloud_id``: the one stored for the observation
    linked to it now (same observation, cloud id and link generation), or an
    unbound seed while no observation is linked to it. The observation part
    and its child rows are read in one SQLite snapshot."""
    with _savepoint(cursor, "load_baseline"):
        return _load_baseline(cursor, cloud_id)


def _load_baseline(cursor, cloud_id: str) -> str:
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
    return _assemble_child_parts(cursor, int(bound_id), int(generation or 0), str(snapshot or ""))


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
#: The same rule in SQL, for a review row aliased ``r`` (S3: per-row units).
CHILD_REVIEW_SQL = ("(r.unit IN ('*', 'images', 'measurements') "
                    "OR r.unit LIKE 'photo:%' OR r.unit LIKE 'measurement:%')")


def covers_children(units) -> bool:
    """Whether any of these review units holds a child row."""
    return any(str(unit) in CHILD_REVIEW_UNITS or is_child_unit(unit) for unit in (units or ()))


def child_writes_reviewed(cursor, observation_id: int) -> bool:
    """Whether an open review holds this observation's children: no
    automatic path uploads, patches, deletes or applies any of them."""
    return covers_children(review_units(cursor, int(observation_id))) \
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
    baseline to keep them from, or the whole row is under review. (Child
    rows are not in an observation baseline: each keeps its own, R2a.)"""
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
    return json.dumps(new, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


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
        cursor.execute(
            "DELETE FROM child_sync_baselines WHERE observation_id IN "
            "(SELECT observation_id FROM observation_sync_baselines WHERE cloud_id = ?)",
            (cloud_value,),
        )
        if observation_id is not None:
            cursor.execute("DELETE FROM child_sync_baselines WHERE observation_id = ?", (int(observation_id),))
        cursor.execute("DELETE FROM observation_sync_baselines WHERE cloud_id = ?", (cloud_value,))
        return
    if observation_id is not None:
        # The observation's own baseline: child rows are baselined one row at
        # a time (``write_child_baseline``, R2a), never by this write.
        text = _without_child_parts(text)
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


def _without_child_parts(text: str) -> str:
    try:
        document = json.loads(text)
    except (TypeError, ValueError):
        return text
    if not isinstance(document, dict):
        return text
    for key in (*CHILD_PARTS, CHILD_PARTS_KEY, "held_children"):
        document.pop(key, None)
    return json.dumps(document, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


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


def baseline_row_version(cursor, observation_id: int) -> int | None:
    """The acknowledged ``row_version`` of the row's baseline (``None``: unknown)."""
    cursor.execute(
        "SELECT row_version FROM observation_sync_baselines WHERE observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    return int(row[0]) if row and row[0] is not None else None


# ── save_observation attempts (D3, D0 §7.2) ─────────────────────────────────

def load_save_attempt(cursor, observation_id: int) -> dict | None:
    """The row's outstanding ``save_observation`` attempt, or ``None``.

    """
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


def store_save_attempt(cursor, observation_id: int, attempt: dict | None) -> bool:
    """Write (or with ``None`` clear) the row's attempt record; ``False``
    when the row has no baseline to carry it."""
    text = None if attempt is None else _value_text(attempt)
    cursor.execute(
        "UPDATE observation_sync_baselines SET attempt = ? WHERE observation_id = ?",
        (text, int(observation_id)),
    )
    return bool(cursor.rowcount)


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


def set_create_marker_state(cursor, observation_id: int, state: str) -> bool:
    cursor.execute(
        "UPDATE observation_sync_create_markers SET state = ? WHERE observation_id = ?",
        (str(state), int(observation_id)),
    )
    return bool(cursor.rowcount)


def delete_create_marker(cursor, observation_id: int) -> None:
    cursor.execute(
        "DELETE FROM observation_sync_create_markers WHERE observation_id = ?", (int(observation_id),),
    )


def create_uncertain_observation_ids(cursor) -> list[int]:
    """Unlinked rows whose create is uncertain (looked up, not found), and
    rows with an uncertain child create (S4b: a photo or measurement INSERT
    whose ``sync_key`` lookup found nothing)."""
    cursor.execute(
        "SELECT m.observation_id FROM observation_sync_create_markers m "
        "JOIN observations o ON o.id = m.observation_id "
        "WHERE (m.state = ? OR (m.state = ? AND o.sync_error_code = 'create_uncertain')) "
        "AND (o.cloud_id IS NULL OR TRIM(o.cloud_id) = '') ORDER BY m.observation_id",
        (CREATE_UNCERTAIN, CREATE_KEYED_COPY),
    )
    ids = [int(row[0]) for row in cursor.fetchall()]
    return sorted(set(ids) | set(uncertain_child_create_observation_ids(cursor)))


def uncertain_child_create_observation_ids(cursor) -> list[int]:
    try:
        rows = cursor.execute(
            "SELECT DISTINCT observation_id FROM observation_sync_child_ops "
            "WHERE op = 'create' AND state = 'uncertain' ORDER BY observation_id"
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc):
            raise
        return []
    return [int(row[0]) for row in rows]


def end_uncertain_child_creates(cursor, observation_id: int) -> int:
    """The user's "Upload again" for an observation's uncertain child
    creates: their records end, and the next sync creates each row once
    more under the same ``sync_key`` (an earlier INSERT that lands after all
    is caught by the unique key and adopted, never duplicated)."""
    cursor.execute(
        "DELETE FROM observation_sync_child_ops WHERE observation_id = ? AND op = 'create' AND state = 'uncertain'",
        (int(observation_id),),
    )
    ended = cursor.rowcount or 0
    if ended:
        # The child work stays owed: the next sync creates the rows again.
        mark_child_pending(cursor, int(observation_id))
    return ended


_SAVE_PAUSE_KEY = "save_budget_paused_until"


def save_paused_until(cursor) -> str | None:
    """The owner-wide ``save_budget`` pause (D0 §3.4): no save before it."""
    cursor.execute("SELECT value FROM observation_sync_meta WHERE key = ?", (_SAVE_PAUSE_KEY,))
    row = cursor.fetchone()
    return str(row[0]) if row and row[0] else None


def set_save_paused_until(cursor, until_iso: str | None) -> None:
    if until_iso:
        cursor.execute(
            "INSERT OR REPLACE INTO observation_sync_meta (key, value) VALUES (?, ?)",
            (_SAVE_PAUSE_KEY, str(until_iso)),
        )
    else:
        cursor.execute("DELETE FROM observation_sync_meta WHERE key = ?", (_SAVE_PAUSE_KEY,))


def baseline_revision(cursor, observation_id: int) -> int:
    cursor.execute(
        "SELECT revision FROM observation_sync_baselines WHERE observation_id = ?",
        (int(observation_id),),
    )
    row = cursor.fetchone()
    return int(row[0]) if row else 0


# ── Unlink and reset ─────────────────────────────────────────────────────────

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
    # Pending jobs stay (owed to the next link, which rebinds them); an
    # outstanding child operation of the old binding can never be
    # settled under another one.
    for table in ("observation_sync_intents", "observation_sync_reviews", "observation_sync_baselines",
                  "observation_sync_create_markers", "child_sync_baselines",
                  "observation_sync_child_ops", "sync_photo_media_signatures"):
        if observation_id is None:
            cursor.execute(f"DELETE FROM {table}")
        else:
            cursor.execute(f"DELETE FROM {table} WHERE observation_id = ?", (int(observation_id),))
    return changed


# ── Shared selectors (push, pull and the UI) ─────────────────────────────────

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
        reissue_covering_reviews(cursor, obs_id, unit)
    _unblock_after_user_edit(cursor, obs_id)
    refresh_sync_status(cursor, obs_id)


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


# ── R2b: staged local file installs (V2) ────────────────────────────────────
#
# A downloaded file never replaces the row's working file in place: it is
# written to a new path, the install is recorded with the old file's
# generation (``stage_file_install``), and a second commit points the row at
# the new path only while the old file still has that generation and the row
# still names it (``finish_file_install``). Neither file is ever deleted.
# An install a crash interrupted is dropped at startup with both files kept.


def file_generation_now(path) -> dict | None:
    """``{'path', 'size', 'mtime_ns', 'sha256'}`` of a file, ``None`` when
    it is missing."""
    import hashlib
    from pathlib import Path

    text = str(path or "").strip()
    if not text:
        return None
    try:
        stat = Path(text).stat()
        digest = hashlib.sha256()
        with Path(text).open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
    except OSError:
        return None
    return {"path": text, "exists": True, "size": int(stat.st_size), "mtime_ns": int(stat.st_mtime_ns),
            "sha256": digest.hexdigest()}


def stage_file_install(cursor, *, image_id: int, reason: str, old_path: str, new_path: str) -> int:
    """Record a pending install of ``new_path`` over the row's ``old_path``
    with the old file's generation now (all ``NULL``: missing)."""
    old = file_generation_now(old_path) or {}
    cursor.execute(
        "INSERT INTO sync_pending_file_installs (image_id, reason, old_path, old_size, old_mtime_ns, old_sha256, "
        "new_path, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (int(image_id), str(reason), str(old_path or ""), old.get("size"), old.get("mtime_ns"), old.get("sha256"),
         str(new_path), _now()),
    )
    return int(cursor.lastrowid)


def finish_file_install(cursor, install_id: int, *, allowed=None) -> dict | None:
    """Point the row at the staged file, in the caller's transaction, only
    while the row still names the old path, the old file still has the
    generation recorded (still missing, when it was missing) and
    ``allowed(cursor, image_row)`` (the sync's binding and review checks)
    holds. Returns the installed file's generation; ``None`` when the
    install was dropped (both files are kept). The record ends either way."""
    record = cursor.execute(
        "SELECT image_id, old_path, old_size, old_mtime_ns, old_sha256, new_path FROM sync_pending_file_installs "
        "WHERE install_id = ?", (int(install_id),)).fetchone()
    if record is None:
        return None
    cursor.execute("DELETE FROM sync_pending_file_installs WHERE install_id = ?", (int(install_id),))
    image_id, old_path, old_size, old_mtime_ns, old_sha256, new_path = record
    row = cursor.execute("SELECT id, observation_id, cloud_id, filepath FROM images WHERE id = ?",
                         (int(image_id),)).fetchone()
    if row is None or str(row[3] or "") != str(old_path or ""):
        return None                 # deleted, or pointed elsewhere since it was staged
    now = file_generation_now(old_path) if str(old_path or "").strip() else None
    if old_size is None:
        if now is not None:
            return None             # a file appeared where none was: kept, not replaced
    elif now is None or (now["size"], now["mtime_ns"], now["sha256"]) != (old_size, old_mtime_ns, old_sha256):
        return None                 # the old file changed since it was staged: kept
    installed = file_generation_now(new_path)
    if installed is None:
        return None
    if allowed is not None and not allowed(cursor, {"id": row[0], "observation_id": row[1], "cloud_id": row[2]}):
        return None
    cursor.execute("UPDATE images SET filepath = ? WHERE id = ?", (str(new_path), int(image_id)))
    return installed


def drop_interrupted_file_installs(cursor) -> int:
    """Startup: an install a crash interrupted is dropped, both files kept
    (its record holds no binding or review to check the switch against;
    the next pull downloads the photo again). Returns the installs dropped."""
    if not _table_exists(cursor, "sync_pending_file_installs"):
        return 0
    cursor.execute("DELETE FROM sync_pending_file_installs")
    return max(0, cursor.rowcount or 0)
