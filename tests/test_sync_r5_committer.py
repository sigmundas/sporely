"""R5, V2: sync state has one writer. The tables that hold it are written by
the state module and, from sync code, only by the committer; the sync code
that writes a content column itself (a file path, a calibration link, a
one-time marker) is a reviewed list."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODULES = [ROOT / "utils/cloud_sync.py", *sorted((ROOT / "utils/cloud_sync_impl").rglob("*.py")),
           ROOT / "utils/spore_summary_sync.py", ROOT / "ui/cloud_conflict_dialog.py"]
COMMITTER = "sync_commit.py"

_WRITE = re.compile(r"\b(?:INSERT(?: OR \w+)? INTO|UPDATE(?: OR \w+)?|DELETE FROM)\s+([a-z_]+|\{)", re.S)
_STATE = re.compile(r"observation_sync_|child_sync_|measurement_tombstones|sync_kept_|sync_photo_|sync_pending_")

#: Raw content writes outside the committer: module -> tables ("{": the table
#: is a variable). Each touches no baseline, review, intent or operation.
CONTENT_WRITES = {
    "cloud_sync.py": {"observations", "images", "spore_measurements"},  # markers, applied fields, link repairs
    "image_push.py": {"images"},                # a photo's link, with its byte work
    "anchors.py": {"images", "image_tombstones"},   # an anchor's link; a protected anchor's removal
    "child_identity.py": {"{"},                 # the one-time legacy marker
    "child_reconcile.py": {"images", "spore_measurements"},     # the ``apply`` of ``commit_child_apply``
    "location_precision.py": {"observations"},  # the one-time precision repair
    "calibrations.py": {"images"},              # a calibration's local id
    "image_pull.py": {"images"},                # a downloaded file's columns
    "observation_create.py": {"observations"},  # "Upload again" unblocks a row
    "observation_identity.py": {"observations"},    # the one-time legacy marker
}
#: The seed helper of tests and the repair script; no sync path calls it.
STATE_WRITES = {"baseline.py": {"child_sync_baselines"}}


def _raw_writes(path: Path) -> set[str]:
    tables = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.JoinedStr):
            text = "".join(part.value if isinstance(part, ast.Constant) else "{" for part in node.values)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value
        else:
            continue
        tables |= set(_WRITE.findall(text))
    return tables


def test_only_the_committer_writes_sync_state():
    found: dict[str, set[str]] = {}
    for path in MODULES:
        if path.name != COMMITTER:
            found.setdefault(path.name, set()).update(_raw_writes(path))
    state = {name: {t for t in tables if _STATE.match(t)} for name, tables in found.items()}
    assert {name: tables for name, tables in state.items() if tables} == STATE_WRITES
    content = {name: tables - state[name] - {"settings", "calibrations"} for name, tables in found.items()}
    assert {name: tables for name, tables in content.items() if tables} == CONTENT_WRITES
