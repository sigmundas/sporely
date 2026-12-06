#!/usr/bin/env python3
"""CI change guard: flag pull requests that change CI or weaken tests.

Run from the protected branch's copy of the repository (pull_request_target
restricted to main), so a pull request can never change the rules it is
checked against. It only reads git objects; it never runs the pull request's
code, and it never uses git text conversion, external diff drivers or
pathspecs built from PR-controlled names.

    change_guard.py --base <sha> --head <sha> [--override]
                    [--protected GLOB ...] [--collect-roots DIR ...]

Exit 0: nothing found, or findings overridden by the owner.
Exit 1: findings (listed on stdout and in the job summary).
Exit 2: usage or git error (fails closed).

Blocking findings:
- protected-path: a CI, repository-configuration, test-tooling, dependency
  lock or interpreter-startup file changed.
- test-file-removed: a collected test file was deleted, or renamed or moved so
  that the test runner no longer collects it.
- test-file-uninspectable: a collected test file became a symlink, submodule
  or binary blob, so its tests cannot be inspected.
- skip-marker-added: an added source line introduces an unconditional skip /
  xfail / only / todo marker or a module-level skip.
- tests-net-removed: more test definitions removed than added.
Notes (not blocking): conditional or runtime skips (skipif, importorskip,
pytest.skip(...)).
Stdlib only, Python 3.9+.
"""
from __future__ import annotations

import argparse
import fnmatch
import os
import re
import subprocess
import sys
from typing import Dict, Iterable, List, NamedTuple, Optional

DEFAULT_PROTECTED = [
    ".github/**",
    "**/.gitattributes", ".gitattributes",
    # Test tooling, configuration and the CI's dependency locks.
    "requirements-test*.txt", "requirements-test*.lock", "requirements*.lock",
    "pytest.ini", ".pytest.ini", "pytest.toml", ".pytest.toml", "tox.ini", "setup.cfg",
    "pyproject.toml", "**/conftest.py", "conftest.py",
    # Modules that would shadow the test runner or run at interpreter start-up.
    "pytest.py", "pytest/**", "_pytest/**", "sitecustomize.py", "usercustomize.py",
    ".nvmrc",
]
TEST_FILE_GLOBS = ["test_*.py", "*_test.py", "*.test.js", "*.test.mjs", "*.test.cjs", "*.test.ts"]
SOURCE_EXTS = (".py", ".js", ".mjs", ".cjs", ".ts")

# Unconditional disabling of tests: blocking.
SKIP_BLOCKING = re.compile(
    r"(pytest\.mark\.(skip|xfail)\b(?!if)|@unittest\.(skip|expectedFailure)\b(?!If|Unless)|"
    r"allow_module_level\s*=\s*True|"
    r"\b(it|test|describe|suite)\.(skip|only|todo)\s*\(|\b(xit|xdescribe|fit|fdescribe)\s*\(|"
    r"\{\s*(skip|todo|only)\s*:\s*(true|['\"]))"
)
# Conditional or runtime skips (platform, optional dependency): reported, not blocking.
SKIP_NOTE = re.compile(
    r"(pytest\.mark\.skipif\b|pytest\.(skip|xfail|importorskip)\s*\(|"
    r"@unittest\.(skipIf|skipUnless)\b|\bself\.skipTest\s*\()"
)
TEST_DEF = re.compile(r"^\s*(async\s+)?def\s+test\w*\s*\(|^\s*(it|test)\s*\(\s*['\"`]", re.M)
ZERO = "0" * 40
_CTRL = re.compile(r"[\x00-\x1f\x7f]")


class Entry(NamedTuple):
    status: str
    old_mode: str
    new_mode: str
    old_sha: str
    new_sha: str
    old_path: str
    new_path: str


def git_bytes(*args: str) -> bytes:
    out = subprocess.run(["git", "-c", "core.quotepath=off", *args], capture_output=True)
    if out.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {out.stderr.decode('utf-8', 'replace').strip()}")
    return out.stdout


def safe(text: str) -> str:
    """Render PR-controlled text inert for logs and Markdown."""
    return _CTRL.sub(lambda m: f"\\x{ord(m.group(0)):02x}", text).replace("`", "'")


def _match(path: str, globs: Iterable[str]) -> bool:
    return any(fnmatch.fnmatchcase(path, g) or fnmatch.fnmatchcase("/" + path, "*/" + g) for g in globs)


def is_collected(path: str, roots: Optional[List[str]]) -> bool:
    """Would the test runner collect this file? Filename rules plus CI's roots."""
    if not path or not _match(os.path.basename(path), TEST_FILE_GLOBS):
        return False
    if not roots:
        return True
    return any(path == r or path.startswith(r.rstrip("/") + "/") for r in roots)


def raw_entries(merge_base: str, head: str) -> List[Entry]:
    raw = git_bytes("diff", "--raw", "-z", "-M", "--no-ext-diff", "--no-textconv", merge_base, head)
    parts = raw.split(b"\0")
    rows, i = [], 0
    while i < len(parts) and parts[i]:
        meta = parts[i].decode("ascii", "replace").lstrip(":").split()
        old_mode, new_mode, old_sha, new_sha, status = meta[0], meta[1], meta[2], meta[3], meta[4][0]
        if status in "RC":
            old_p, new_p = parts[i + 1], parts[i + 2]
            i += 3
        else:
            old_p = new_p = parts[i + 1]
            i += 2
        rows.append(Entry(status, old_mode, new_mode, old_sha, new_sha,
                          old_p.decode("utf-8", "replace"), new_p.decode("utf-8", "replace")))
    return rows


def blob_text(sha: str, mode: str) -> Optional[str]:
    """Text of a regular-file blob, '' for none, None if not inspectable."""
    if sha == ZERO:
        return ""
    if not mode.startswith("100"):  # 120000 symlink, 160000 gitlink
        return None
    data = git_bytes("cat-file", "blob", sha)
    if b"\0" in data[:8192]:
        return None
    return data.decode("utf-8", "replace")


def added_lines(old_sha: str, new_sha: str) -> List[str]:
    if new_sha == ZERO:
        return []
    if old_sha == ZERO:
        return (blob_text(new_sha, "100644") or "").splitlines()
    out = git_bytes("diff", "-U0", "--no-ext-diff", "--no-textconv", old_sha, new_sha).decode("utf-8", "replace")
    return [l[1:] for l in out.splitlines() if l.startswith("+") and not l.startswith("+++")]


def find_issues(base: str, head: str, protected: List[str], roots: Optional[List[str]] = None,
                notes: Optional[List[str]] = None) -> List[str]:
    """Blocking findings; non-blocking observations are appended to `notes`."""
    notes = notes if notes is not None else []
    issues: List[str] = []
    merge_base = git_bytes("merge-base", base, head).decode().strip()
    net_tests = 0
    for e in raw_entries(merge_base, head):
        paths = {e.old_path, e.new_path}
        hit = next((p for p in paths if _match(p, protected)), None)
        if hit is not None:
            issues.append(f"protected-path: {e.status} {safe(hit)}")
        old_collected = e.status != "A" and is_collected(e.old_path, roots)
        new_collected = e.status != "D" and is_collected(e.new_path, roots)
        if old_collected and not new_collected:
            what = f"{e.status} {safe(e.old_path)}" + (f" -> {safe(e.new_path)}" if e.status in "RC" else "")
            issues.append(f"test-file-removed: {what}")
        old_text = blob_text(e.old_sha, e.old_mode) if old_collected else ""
        new_text = blob_text(e.new_sha, e.new_mode) if new_collected else ""
        if (old_collected and old_text is None) or (new_collected and new_text is None):
            issues.append(f"test-file-uninspectable: {e.status} {safe(e.new_path)} (symlink, submodule or binary)")
            continue
        net_tests += len(TEST_DEF.findall(new_text or "")) - len(TEST_DEF.findall(old_text or ""))
        if e.status == "D" or not e.new_path.endswith(SOURCE_EXTS) or not e.new_mode.startswith("100"):
            continue
        old_sha = e.old_sha if e.old_mode.startswith("100") else ZERO
        for line in added_lines(old_sha, e.new_sha):
            if SKIP_BLOCKING.search(line):
                issues.append(f"skip-marker-added: {safe(e.new_path)}: {safe(line.strip()[:120])}")
            elif SKIP_NOTE.search(line):
                notes.append(f"conditional-skip-added: {safe(e.new_path)}: {safe(line.strip()[:120])}")
    if net_tests < 0:
        issues.append(f"tests-net-removed: {-net_tests} more test definitions removed than added")
    return issues


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="CI change guard")
    ap.add_argument("--base", required=True)
    ap.add_argument("--head", required=True)
    ap.add_argument("--override", action="store_true",
                    help="the owner approved this exact head: report but do not fail")
    ap.add_argument("--protected", nargs="*", default=None)
    ap.add_argument("--collect-roots", nargs="*", default=None,
                    help="directories the CI collects tests from (default: anywhere)")
    args = ap.parse_args(argv)
    notes: List[str] = []
    try:
        issues = find_issues(args.base, args.head, args.protected or DEFAULT_PROTECTED,
                             args.collect_roots, notes)
    except (RuntimeError, IndexError, ValueError) as exc:
        print(f"change guard: cannot scan this pull request: {safe(str(exc))[:400]}")
        return 2
    lines = (["Change guard: no CI or test-weakening changes found."] if not issues else
             ["Change guard findings (owner approval required):", *[f"- {i}" for i in issues]])
    if notes:
        lines += ["Notes (not blocking; check they are justified):", *[f"- {n}" for n in notes]]
    if issues and args.override:
        lines.append("Owner approval for this head commit present: reported, not failing.")
    print("\n".join(lines))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
    return 1 if issues and not args.override else 0


if __name__ == "__main__":
    sys.exit(main())
