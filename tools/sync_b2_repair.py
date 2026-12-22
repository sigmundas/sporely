"""One-time local repair for the sync-integrity B2 migration (desktop only).

Run once, with Sporely closed, on the profile the app uses (the
``SPORELY_PROFILE`` / ``SPORELY_APP_DATA_DIR`` environment as the app reads
it). Dry run by default: it only reports. ``--apply`` writes, in one local
transaction. It never contacts the cloud.

What the B2 migration (``ensure_observation_sync_state_schema``) cannot
decide offline, this script reports, and with ``--apply`` turns into local
pending work for the next sync to classify against the cloud:

1. **Held legacy rows.** Rows that were ``dirty`` before B2 are held and
   child-pending. The script lists the units whose local value differs from
   the baseline (the real comparator) and, with ``--apply``, records an
   intent for each (intent spec §6 "candidates"), so D3 knows what the user
   changed. The row stays held: the next sync reads the cloud first.
2. **Clean rows that differ from their baseline.** A row stamped synced over
   an edit made while a push ran (audit D3) holds a local value its baseline
   does not. With ``--apply`` each becomes held with candidate intents, so
   the next sync classifies it three-way instead of leaving the edit unsent.
3. **Linked rows without a usable baseline** (none, or stored for another
   link): reported; the next sync takes its no-baseline paths.
4. **Leftover ``settings`` snapshots** (``sporely_cloud_snapshot_obs_*``):
   reported; ``--apply`` deletes them (the baseline table replaced them).

Usage::

    .venv/bin/python -m tools.sync_b2_repair            # report only
    .venv/bin/python -m tools.sync_b2_repair --apply    # write
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys

from database import observation_sync_state as state
from database import schema


def _differing_units(local_row: dict, snapshot_text: str) -> list[str]:
    from utils.cloud_sync_impl.baseline import _parse_cloud_observation_snapshot
    from utils.cloud_sync_impl.push_payloads import (
        _baseline_observation_compare_payload,
        _observation_compare_payload,
    )
    from utils.cloud_sync_impl.reconciliation.fields import CLASSIFIED_OBSERVATION_FIELDS
    import utils.cloud_sync_impl.reconciliation.compare as compare

    baseline = _parse_cloud_observation_snapshot(snapshot_text).get("observation") or {}
    if not baseline:
        return []
    local_payload = _observation_compare_payload(local_row, local=True)
    base_payload = _baseline_observation_compare_payload(baseline)
    units: list[str] = []
    for field in CLASSIFIED_OBSERVATION_FIELDS:
        if field not in baseline:
            continue
        if compare.same_observation(field, local_payload.get(field), base_payload.get(field)):
            continue
        column = "sharing_scope" if field == "visibility" else field
        unit = state.unit_for_column(column)
        if unit is not None and unit not in units:
            units.append(unit)
    return units


def survey(conn: sqlite3.Connection) -> dict:
    """What the repair would do; read-only."""
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    report: dict = {"held": [], "clean_differs": [], "no_baseline": [], "legacy_settings_keys": []}
    rows = cursor.execute(
        "SELECT * FROM observations WHERE cloud_id IS NOT NULL AND TRIM(cloud_id) <> ''"
    ).fetchall()
    for row in rows:
        local = dict(row)
        snapshot = state.load_baseline(cursor, local["cloud_id"])
        if not snapshot:
            report["no_baseline"].append(local["id"])
            continue
        units = _differing_units(local, snapshot)
        intents = set(_intent_units(cursor, local["id"]))
        if local.get("sync_held"):
            report["held"].append({"id": local["id"], "units": units, "has_intents": sorted(intents)})
        elif str(local.get("sync_status") or "") == "synced" and units:
            report["clean_differs"].append({"id": local["id"], "units": units})
    report["legacy_settings_keys_kept"] = []
    if cursor.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='settings'").fetchone():
        for (key,) in cursor.execute(
            "SELECT key FROM settings WHERE key LIKE ?", (f"{state.LEGACY_SNAPSHOT_SETTING_PREFIX}%",),
        ).fetchall():
            cloud_id = key[len(state.LEGACY_SNAPSHOT_SETTING_PREFIX):]
            migrated = cursor.execute(
                "SELECT 1 FROM observation_sync_baselines WHERE cloud_id = ?", (cloud_id,),
            ).fetchone()
            # Deleted only when its baseline exists in the table; otherwise kept.
            report["legacy_settings_keys" if migrated else "legacy_settings_keys_kept"].append(key)
    return report


def _intent_units(cursor, observation_id: int) -> list[str]:
    return [r[0] for r in cursor.execute(
        "SELECT unit FROM observation_sync_intents WHERE observation_id = ?", (observation_id,),
    )]


def apply(conn: sqlite3.Connection, report: dict) -> dict:
    """Write the repair in one transaction; returns counts."""
    cursor = conn.cursor()
    counts = {"intents_rows": 0, "held": 0, "settings_deleted": 0}
    for entry in report["held"]:
        missing = [unit for unit in entry["units"] if unit not in entry["has_intents"]]
        if missing:
            state.record_local_unit_edit(cursor, entry["id"], missing)
            counts["intents_rows"] += 1
        state.hold_for_sync(cursor, entry["id"])
    for entry in report["clean_differs"]:
        state.record_local_unit_edit(cursor, entry["id"], entry["units"])
        state.hold_for_sync(cursor, entry["id"])
        counts["intents_rows"] += 1
        counts["held"] += 1
    for key in report["legacy_settings_keys"]:
        cursor.execute("DELETE FROM settings WHERE key = ?", (key,))
        counts["settings_deleted"] += 1
    conn.commit()
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="write the repair (default: report only)")
    args = parser.parse_args(argv)
    path = schema.get_database_path()
    print(f"database: {path}")
    if args.apply:
        conn = sqlite3.connect(path)
    else:
        # A dry run reads the profile only: the migration runs on an
        # in-memory copy, so the report shows the migrated state and the
        # file is never written.
        source = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        conn = sqlite3.connect(":memory:")
        source.backup(conn)
        source.close()
    try:
        if args.apply and not state.sync_state_migrated(conn.cursor()):
            # One migration entry point (owner decision 2026-12-22): the
            # app's startup migration, with its repairs before it.
            print("refused: this profile has not been migrated; start Sporely once, then run this again")
            return 2
        if not args.apply:
            state.ensure_observation_sync_state_schema(conn.cursor())
            conn.commit()
        report = survey(conn)
        print(json.dumps(report, indent=2, sort_keys=True))
        if args.apply:
            print(json.dumps(apply(conn, report), sort_keys=True))
        else:
            print("dry run: nothing written (pass --apply to write)")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
