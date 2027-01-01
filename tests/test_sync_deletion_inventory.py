"""The sync-integrity deletion inventory, checked against the code.

The plan (``docs/plans/active/2026-12-14-sync-integrity-audit.md`` §8) lists
the mechanisms the target architecture removes. Whole-symbol deletions are
tracked here so a landing milestone cannot leave its obsolete code behind:

- ``pending``: the replacement has not landed; the symbol must still exist in
  production code (so the inventory stays accurate: a symbol that disappears
  without its entry being updated fails here).
- ``removed``: the replacement has landed; the symbol must not appear in
  production code or in the tests.

The PR that lands a replacement flips its entries to ``removed`` in the same
change. Partial deletions (the observation half of a function that keeps a
child-row role until D6) are reviewed by hand against §8; they are not here.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PRODUCTION = [ROOT / "utils", ROOT / "database", ROOT / "ui", ROOT / "main.py"]
TESTS = [ROOT / "tests"]


@dataclass(frozen=True)
class Entry:
    item: int        # row number in the plan's §8 table
    symbol: str
    milestone: str   # where the deletion lands
    status: str      # "pending" or "removed"


INVENTORY: tuple[Entry, ...] = (
    # B2: edit generation and one transactional sync commit
    Entry(2, "_clear_observation_dirty_if_no_real_changes", "B2", "removed"),
    Entry(3, "CONFLICT_REVIEW_PENDING_MARKER", "B2", "removed"),
    Entry(3, "_set_observation_conflict_review_pending", "B2", "removed"),
    Entry(4, "_cloud_observation_snapshot_key", "B2", "removed"),
    Entry(1, "_stamp_observation_synced", "B2", "removed"),
    Entry(1, "_set_observation_sync_state", "B2", "removed"),
    Entry(3, "mark_observation_sync_dirty", "B2", "removed"),
    Entry(4, "_SETTING_CLOUD_OBS_SNAPSHOT_PREFIX", "B2", "removed"),
    # B3: compatibility code
    Entry(5, "_clear_legacy_recovery_marker", "B3", "pending"),
    Entry(5, "legacy_recovery_pending", "B3", "pending"),
    Entry(6, "_observation_identity_columns_unsupported", "B3", "pending"),
    Entry(6, "_observation_location_provenance_unsupported", "B3", "pending"),
    Entry(6, "_sync_key_column_unsupported", "B3", "pending"),
    Entry(6, "_MISSING_IDENTITY_COLUMN_PATTERN", "B3", "pending"),
    Entry(6, "_MISSING_LOCATION_PROVENANCE_COLUMN_PATTERN", "B3", "pending"),
    # C1: field registry
    Entry(7, "_CONFLICT_COMPARE_FIELDS", "C1", "removed"),
    Entry(7, "_OBS_PUSH_COLS", "C1", "removed"),
    Entry(7, "_SNAPSHOT_OBS_FIELDS", "C1", "removed"),
    # C3: species_guess as derived text
    Entry(10, "EXPLICIT_GUESS_SNAPSHOT_KEY", "C3", "pending"),
    # D3: one save per observation (stage 2: the conflict-resolution executor)
    Entry(8, "resolve_conflict_keep_local", "D3", "removed"),
    Entry(8, "resolve_conflict_keep_cloud", "D3", "removed"),
    Entry(8, "resolve_conflict_merge", "D3", "removed"),
    Entry(9, "withhold_observation_fields", "D3", "removed"),
    Entry(9, "_unsettled_observation_fields_after_plan", "D3", "removed"),
    Entry(11, "_merge_cloud_selected_ai_fields", "D3", "removed"),
    Entry(11, "_adopt_merge_filled_ai_fields_locally", "D3", "removed"),
    Entry(14, "_sync_observation_selected_taxon", "D3", "removed"),
    Entry(14, "_maybe_clear_stale_cloud_identity", "D3", "removed"),
    Entry(14, "_verify_identity_clear_landed", "D3", "removed"),
    Entry(14, "clear_observation_selected_taxon", "D3", "removed"),
    Entry(14, "CloudSyncTaxonIdentityMixin", "D3", "removed"),
    Entry(15, "_push_attributed_location", "D3", "removed"),
    Entry(15, "set_observation_location", "D3", "removed"),
)


def _files(roots: list[Path]):
    for root in roots:
        if root.is_file():
            yield root
        elif root.is_dir():
            yield from (p for p in root.rglob("*.py") if "__pycache__" not in p.parts)


def _references(symbol: str, roots: list[Path]) -> list[str]:
    pattern = re.compile(rf"\b{re.escape(symbol)}\b")
    here = Path(__file__).resolve()
    return [
        str(path.relative_to(ROOT))
        for path in _files(roots)
        if path.resolve() != here and pattern.search(path.read_text(encoding="utf-8", errors="ignore"))
    ]


def test_every_entry_has_a_known_status_and_milestone():
    for entry in INVENTORY:
        assert entry.status in {"pending", "removed"}, entry
        assert re.fullmatch(r"[A-D][0-9]", entry.milestone), entry


@pytest.mark.parametrize("entry", INVENTORY, ids=lambda e: f"{e.milestone}-{e.symbol}")
def test_the_inventory_matches_the_code(entry: Entry):
    in_production = _references(entry.symbol, PRODUCTION)
    if entry.status == "pending":
        assert in_production, (
            f"{entry.symbol} is gone from production code: mark §8 item {entry.item} "
            f"'removed' here if its {entry.milestone} replacement has landed"
        )
    else:
        leftovers = in_production + _references(entry.symbol, TESTS)
        assert not leftovers, (
            f"§8 item {entry.item} is marked removed, but {entry.symbol} is still "
            f"referenced in: {', '.join(leftovers)}"
        )
