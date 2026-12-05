#!/usr/bin/env python3
"""CI change guard: flag pull requests that change CI or weaken tests.

Run from the BASE branch's copy of the repository (pull_request_target), so a
pull request can never change the rules it is checked against. It only reads
git objects; it never runs the pull request's code.

    change_guard.py --base <sha> --head <sha> [--override]
                    [--protected GLOB ...] [--tests GLOB ...]

Exit 0: nothing found, or findings overridden by the owner's label.
Exit 1: findings (listed on stdout and in the job summary).
Exit 2: usage or git error (fails closed).

Findings:
- protected-path: a CI, repository-configuration or test-tooling file changed.
- test-file-removed: a test file was deleted or renamed away.
- skip-marker-added: an added line introduces an unconditional skip / xfail / only / todo
  marker (conditional skips such as skipif and importorskip are reported as notes).
- tests-net-removed: more test definitions removed than added.
Stdlib only, Python 3.9+.
"""
from __future__ import annotations

import argparse
import fnmatch
import os
import re
import subprocess
import sys
from typing import Iterable, List, Tuple

DEFAULT_PROTECTED = [
    ".github/**",
    "requirements-test*.txt", "requirements-test*.lock",
    "pytest.ini", "tox.ini", "setup.cfg",
    "**/conftest.py", "conftest.py",
    ".nvmrc",
]
DEFAULT_TESTS = [
    "tests/**", "**/tests/**",
    "**/test_*.py", "test_*.py", "**/*_test.py",
    "**/*.test.js", "**/*.test.mjs", "**/*.test.ts", "*.test.js", "*.test.mjs",
]
# Unconditional disabling of tests: blocking.
SKIP_BLOCKING = re.compile(
    r"(pytest\.mark\.(skip|xfail)\b(?!if)|@unittest\.(skip|expectedFailure)\b(?!If|Unless)|"
    r"\b(it|test|describe|suite)\.(skip|only|todo)\s*\(|\b(xit|xdescribe|fit|fdescribe)\s*\(|"
    r"\{\s*(skip|todo|only)\s*:\s*(true|['\"]))"
)
# Conditional or runtime skips (platform, optional dependency): reported, not blocking.
SKIP_NOTE = re.compile(
    r"(pytest\.mark\.skipif\b|pytest\.(skip|xfail|importorskip)\s*\(|"
    r"@unittest\.(skipIf|skipUnless)\b|\bself\.skipTest\s*\()"
)
TEST_DEF = re.compile(r"^\s*(async\s+)?def\s+test\w*\s*\(|^\s*(it|test)\s*\(\s*['\"`]")


def git(*args: str) -> str:
    out = subprocess.run(["git", *args], capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {out.stderr.strip()}")
    return out.stdout


def _match(path: str, globs: Iterable[str]) -> bool:
    return any(fnmatch.fnmatchcase(path, g) or fnmatch.fnmatchcase("/" + path, "*/" + g) for g in globs)


def changed_files(base: str, head: str) -> List[Tuple[str, str, str]]:
    """(status, old_path, new_path) for base...head, with rename detection."""
    rows = []
    raw = git("diff", "--name-status", "-M", "-z", f"{base}...{head}")
    parts = raw.split("\0")
    i = 0
    while i < len(parts) and parts[i]:
        status = parts[i]
        if status[0] in "RC":
            rows.append((status[0], parts[i + 1], parts[i + 2]))
            i += 3
        else:
            rows.append((status[0], parts[i + 1], parts[i + 1]))
            i += 2
    return rows


def diff_lines(base: str, head: str, path: str) -> Tuple[List[str], List[str]]:
    added, removed = [], []
    for line in git("diff", "-U0", f"{base}...{head}", "--", path).splitlines():
        if line.startswith("+") and not line.startswith("+++"):
            added.append(line[1:])
        elif line.startswith("-") and not line.startswith("---"):
            removed.append(line[1:])
    return added, removed


def find_issues(base: str, head: str, protected: List[str], tests: List[str],
                notes: List[str] = None) -> List[str]:
    """Blocking findings; non-blocking observations are appended to `notes`."""
    issues = []
    notes = notes if notes is not None else []
    net_tests = 0
    for status, old, new in changed_files(base, head):
        for p in {old, new}:
            if _match(p, protected):
                issues.append(f"protected-path: {status} {p}")
                break
        if _match(old, tests) and (status == "D" or (status == "R" and not _match(new, tests))):
            issues.append(f"test-file-removed: {status} {old}" + (f" -> {new}" if status == "R" else ""))
        if status == "D":
            if _match(old, tests):
                net_tests -= sum(1 for l in git("show", f"{base}:{old}").splitlines() if TEST_DEF.search(l))
            continue
        added, removed = diff_lines(base, head, new)
        for line in added:
            if SKIP_BLOCKING.search(line):
                issues.append(f"skip-marker-added: {new}: {line.strip()[:160]}")
            elif SKIP_NOTE.search(line):
                notes.append(f"conditional-skip-added: {new}: {line.strip()[:160]}")
        if _match(new, tests) or _match(old, tests):
            net_tests += sum(1 for l in added if TEST_DEF.search(l))
            net_tests -= sum(1 for l in removed if TEST_DEF.search(l))
    if net_tests < 0:
        issues.append(f"tests-net-removed: {-net_tests} more test definitions removed than added")
    return issues


def main(argv: List[str] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", required=True)
    ap.add_argument("--head", required=True)
    ap.add_argument("--override", action="store_true",
                    help="the owner's override label is present: report but do not fail")
    ap.add_argument("--protected", nargs="*", default=None)
    ap.add_argument("--tests", nargs="*", default=None)
    args = ap.parse_args(argv)
    try:
        notes: List[str] = []
        issues = find_issues(args.base, args.head, args.protected or DEFAULT_PROTECTED,
                             args.tests or DEFAULT_TESTS, notes)
    except RuntimeError as exc:
        print(f"change guard: {exc}")
        return 2
    lines = (["Change guard: no CI or test-weakening changes found."] if not issues else
             ["Change guard findings (owner approval required):", *[f"- {i}" for i in issues]])
    if notes:
        lines += ["Notes (not blocking; check they are justified):", *[f"- {n}" for n in notes]]
    if issues and args.override:
        lines.append("Owner override label present: reported, not failing.")
    print("\n".join(lines))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    return 1 if issues and not args.override else 0


if __name__ == "__main__":
    sys.exit(main())
