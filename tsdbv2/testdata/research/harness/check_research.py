#!/usr/bin/env python3
"""Fast sanity checks for the research asset tree (no benchmarks are run)."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
REPO = RESEARCH.parents[2]

STUDIES = [
    "archive_profile", "clock_steps", "flush_tail", "frame_cost", "frame_fallback",
    "ingest_cpu", "ingest_waits", "last_timestamp", "managed_store", "mem_index",
    "merge_schedule", "order_check", "sealed_pairs", "value_split", "write_budget",
    "write_current", "write_matrix", "write_pprof", "zstd_policy_20261222",
    "memory_layout_20261223", "compression_gap_20261223",
]
STRICT_DOCS = [
    RESEARCH / "README.md", RESEARCH / "INDEX.md", RESEARCH / "HANDOFF.md",
    RESEARCH / "MIGRATION.md", HERE / "README.md",
    RESEARCH / "studies" / "README.md", RESEARCH / "AGENTS.md",
    RESEARCH / "studies" / "zstd_policy_20261222" / "README.md",
    RESEARCH / "studies" / "zstd_policy_20261222" / "RESULTS.md",
    RESEARCH / "studies" / "zstd_policy_20261222" / "VALIDATION.md",
    RESEARCH / "studies" / "compression_gap_20261223" / "README.md",
    RESEARCH / "OPTIMIZATION_PLAN.md",
]
LINK_RE = re.compile(r"\]\(([^)\s]+)\)")


def check_text_refs() -> list[str]:
    bad = []
    skip = {".git", "bin", ".gocache", ".modcache", ".smoke-data", ".idea", ".zcode", ".claude", "__pycache__"}
    # These files intentionally document the old location for migration.
    allow_old_path = {
        "tsdbv2/testdata/research/README.md",
        "tsdbv2/testdata/research/MIGRATION.md",
        "tsdbv2/testdata/research/harness/README.md",
        "tsdbv2/testdata/research/harness/check_research.py",
    }
    for p in REPO.rglob("*"):
        if not p.is_file() or any(part in skip for part in p.parts):
            continue
        if p.suffix.lower() in {".png", ".zip", ".gz", ".exe", ".pprof", ".part", ".bin"}:
            continue
        try:
            text = p.read_text(encoding="utf-8")
        except Exception:
            continue
        if p.relative_to(REPO).as_posix() in allow_old_path:
            continue
        if "testdata/batchdiag" in text or "testdata\\batchdiag" in text:
            bad.append(f"stale batchdiag path in {p.relative_to(REPO)}")
    return bad


def check_python() -> list[str]:
    bad = []
    for p in sorted(RESEARCH.rglob("*.py")):
        try:
            compile(p.read_text(encoding="utf-8"), str(p), "exec")
        except Exception as exc:
            bad.append(f"python syntax: {p.relative_to(REPO)}: {exc}")
        text = p.read_text(encoding="utf-8")
        for m in re.finditer(r"HERE\.parents\[(\d+)\]", text):
            idx = int(m.group(1))
            here = p.parent.resolve()
            if idx >= len(here.parents):
                bad.append(f"invalid HERE.parents[{idx}] in {p.relative_to(REPO)}")
    return bad


def check_links(strict_docs: list[Path], legacy_docs: list[Path]) -> tuple[list[str], list[str]]:
    strict_bad, legacy_bad = [], []
    seen = set()
    for p in strict_docs + legacy_docs:
        p = p.resolve()
        if p in seen or not p.exists():
            continue
        seen.add(p)
        text = p.read_text(encoding="utf-8", errors="replace")
        for m in LINK_RE.finditer(text):
            raw = m.group(1)
            if raw.startswith(("http://", "https://", "#", "mailto:")):
                continue
            target = raw.split("#", 1)[0]
            if not target:
                continue
            dest = Path(target) if target.startswith("/") else (p.parent / target).resolve()
            if not dest.exists():
                msg = f"{p.relative_to(REPO)} -> {raw}"
                (strict_bad if p in set(x.resolve() for x in strict_docs) else legacy_bad).append(msg)
    return strict_bad, legacy_bad


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--strict", action="store_true", help="also fail on legacy study link debt")
    args = parser.parse_args()
    errors: list[str] = []
    for name in STUDIES:
        if not (RESEARCH / "studies" / name).is_dir():
            errors.append(f"missing study directory: {name}")
    index = (RESEARCH / "INDEX.md").read_text(encoding="utf-8")
    for name in STUDIES:
        if f"studies/{name}" not in index:
            errors.append(f"study not indexed: {name}")
    for marker in ("README.md", "HANDOFF.md", "INDEX.md"):
        if marker not in (REPO / "AGENTS.md").read_text(encoding="utf-8"):
            errors.append(f"AGENTS.md does not link research {marker}")
    errors += check_text_refs()
    errors += check_python()
    strict_bad, legacy_bad = check_links(STRICT_DOCS, sorted((RESEARCH / "studies").rglob("*.md")))
    errors += [f"broken hub/new link: {x}" for x in strict_bad]
    if args.strict:
        errors += [f"broken legacy study link: {x}" for x in legacy_bad]
    print(f"studies={len(STUDIES)} python_files={len(list(RESEARCH.rglob('*.py')))} "
          f"strict_link_errors={len(strict_bad)} legacy_study_link_debt={len(legacy_bad)}")
    for x in errors:
        print("ERROR:", x)
    if legacy_bad and not args.strict:
        print("note: historical study links to renamed production files are reported only with --strict "
              f"({len(legacy_bad)} entries; see HANDOFF.md documentation debt).")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
