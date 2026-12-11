"""Preview or archive obsolete source files from the TLCN project."""

import argparse
import re
import sys
from os import walk
from pathlib import Path
from tempfile import mkdtemp

MARTS = Path("src/gold/marts")
BACKUPS = (
    "src/bronze/ingest_api.py.p1_backup",
    "src/bronze/ingest_bbw_coffee.py.p1_backup",
    "src/bronze/ingest_bbw_fuel.py.p1_backup",
    "src/bronze/ingest_historical.py.p1_backup",
    "src/bronze/ingest_open_meteo.py.p1_backup",
    "src/bronze/run_logging.py.p1_backup",
    "src/bronze/run_logging.py.p1_backup.2",
    "src/gold/marts/build_mart_coffee_price_trends.py.bak",
    "src/iceberg/gold_foundation_dimensions.py.bak",
    "src/iceberg/silver_vicofa_articles.py.before_ingestion_patch.bak",
)
LEGACY = (
    "build_mart_coffee_export_annual.py",
    "build_mart_coffee_market_daily.py",
    "build_mart_coffee_production_annual.py",
    "build_mart_coffee_supply_demand.py",
    "build_mart_coffee_trade_monthly.py",
    "build_mart_fuel_price_impact.py",
    "build_mart_robusta_stock_analysis.py",
)
FINISHED_CHECKS = (
    "audit_mart_candidate_changes.py",
    "inspect_dashboard_latest.py",
    "inspect_dashboard_summary.py",
    "inspect_gold_kpis.py",
    "verify_gold_mart.py",
    "verify_kpi_type.py",
)
SOURCE_SUFFIXES = {".py", ".ps1", ".sh", ".bat", ".cmd", ".sql", ".yml", ".yaml", ".json", ".toml", ".ipynb"}
SKIP_DIRS = {"__pycache__", "source-data", "raw_data", "data", "logs", ".git", ".venv", "venv", "node_modules"}


def checked_file(root, relative):
    path = root / relative
    if path.resolve() != path:
        raise RuntimeError(f"Refusing redirected path: {relative}")
    return path.is_file()


def source_files(root):
    yield from (path for path in root.iterdir() if path.is_file())
    for name in ("src", "infrastructure", "dashboard", "scripts", "tests", ".github"):
        folder = root / name
        for directory, subdirs, filenames in walk(folder):
            subdirs[:] = [child for child in subdirs if child not in SKIP_DIRS]
            yield from (Path(directory, filename) for filename in filenames)


def reference_name(path):
    return path.stem if path.suffix == ".py" else path.name


def find_references(root, candidates):
    names = {reference_name(item).casefold() for item in candidates}
    if not names:
        return {}
    alternatives = "|".join(re.escape(name) for name in sorted(names, key=lambda name: (-len(name), name)))
    pattern = re.compile(r"\b(?:" + alternatives + r")\b", re.IGNORECASE)
    refs = {}
    excluded = {root / p for p in candidates} | {Path(__file__).resolve()}
    for path in source_files(root):
        if path in excluded or path.suffix not in SOURCE_SUFFIXES:
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            for stem in set(pattern.findall(line)):
                refs.setdefault(stem.casefold(), set()).add(f"{path.relative_to(root)}:{number}")
    return refs


def cleanup(root, group, apply_changes):
    if not (root / "run_spark.ps1").is_file() or not (root / MARTS / "build_mart_consolidation_candidates.py").is_file():
        raise RuntimeError("Run from the TLCN repository root or specify it with --repo.")

    if group == "safe":
        candidates = [
            Path(name) for name in BACKUPS
            if checked_file(root, Path(name)) and checked_file(root, Path(name.split(".py", 1)[0] + ".py"))
        ]
        candidates.extend(MARTS / name for name in FINISHED_CHECKS if checked_file(root, MARTS / name))
    else:
        candidates = [MARTS / name for name in LEGACY if checked_file(root, MARTS / name)]

    refs = find_references(root, candidates)
    for item in candidates:
        for ref in sorted(refs.get(reference_name(item).casefold(), ())):
            print(f"KEEP_REFERENCED: {item} <- {ref}")
    planned = [p for p in candidates if reference_name(p).casefold() not in refs]
    for item in planned:
        print(f"PLAN_ARCHIVE: {item}")
    print(f"PLAN_ARCHIVE_COUNT: {len(planned)}")

    if not apply_changes:
        print("CODE_CLEANUP_PREVIEW_PASSED")
        return
    if refs:
        raise RuntimeError("Source references remain. Remove or migrate them before applying this group.")
    if not planned:
        print("CODE_CLEANUP_PASSED: no files to archive")
        return

    archive = Path(mkdtemp(prefix="tlcn-code-archive-", dir=root.parent))
    print(f"ARCHIVE_PATH: {archive}", flush=True)
    for item in planned:
        source = root / item
        target = archive / item
        target.parent.mkdir(parents=True, exist_ok=True)
        source.rename(target)
        print(f"ARCHIVED: {item}", flush=True)
    print(f"CODE_CLEANUP_PASSED: {len(planned)} files archived")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="Path to the TLCN repository.")
    parser.add_argument("--group", choices=("safe", "legacy"), default="safe")
    parser.add_argument("--apply", action="store_true", help="Move files to an archive next to the repository.")
    args = parser.parse_args()
    try:
        cleanup(args.repo.resolve(), args.group, args.apply)
    except (OSError, RuntimeError) as error:
        print(f"CODE_CLEANUP_BLOCKED: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
