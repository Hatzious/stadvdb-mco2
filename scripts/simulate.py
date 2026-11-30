#!/usr/bin/env python3
"""Run headless concurrency/replication scenarios and save the results for the report.

Examples (from the repo root, with .streamlit/secrets.toml set up):

    uv run python scripts/simulate.py concurrent-update --row-id 12345 --all-levels
    uv run python scripts/simulate.py concurrent-update --row-id 12345 --operation delete --isolation "READ COMMITTED"
    uv run python scripts/simulate.py replication --row-id 12345 --node-down

Results go to data/simulation/ (git-ignored). Requires the SSH tunnel when run from a laptop.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))

import db  # noqa: E402  (path must be set before importing the app modules)
import scenarios  # noqa: E402
from settings import load_settings  # noqa: E402

CSV_HEADER = [
    "scenario", "isolation", "row_id", "time_ms", "transaction",
    "server", "step", "detail", "outcome", "summary",
]


def show(copy: object) -> str:
    """One copy as short text for the console."""
    if copy is None:
        return "(missing)"
    return f"delay={copy.stop_arrival_delay}, type={copy.service_type}"


def print_result(result: scenarios.ScenarioResult) -> None:
    print(f"\n=== {result.name} | {result.isolation} | row {result.row_id} ===")
    for name, outcome in result.outcomes.items():
        print(f"  {name}: {outcome}")
    for label, copies in (
        ("before", result.copies_before),
        ("during", result.copies_during),
        ("after ", result.copies_after),
    ):
        if copies:
            print(f"  copies {label}: " + " | ".join(
                f"server {sid}: {show(copy)}" for sid, copy in sorted(copies.items())
            ))
    verdict = "CONSISTENT" if result.consistent else "FAILED"
    print(f"  {verdict}: {result.detail}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scenario", choices=["concurrent-update", "replication"])
    parser.add_argument("--row-id", type=int, required=True, help="an existing ID from the Records page")
    parser.add_argument("--isolation", choices=db.ISOLATION_LEVELS, default=db.DEFAULT_ISOLATION)
    parser.add_argument("--all-levels", action="store_true", help="run all four isolation levels")
    parser.add_argument("--operation", choices=["update", "delete"], default="update",
                        help="what the transactions do to the row (delete needs a different ID on later runs)")
    parser.add_argument("--hold", type=float, default=3.0, help="seconds to hold a lock / the log entry")
    parser.add_argument("--node-down", action="store_true",
                        help="replication only: mark the target down, then deliver after recovery")
    parser.add_argument("--output", default=str(ROOT / "data" / "simulation"), help="output folder")
    args = parser.parse_args()

    if args.node_down and args.scenario != "replication":
        parser.error("--node-down only applies to the replication scenario")
    if args.all_levels and args.operation == "delete":
        parser.error(
            "--all-levels with --operation delete would remove the row on the first level; "
            "run one level at a time with a different --row-id"
        )

    settings = load_settings()
    levels = list(db.ISOLATION_LEVELS) if args.all_levels else [args.isolation]
    results: list[scenarios.ScenarioResult] = []
    for level in levels:
        if args.scenario == "concurrent-update":
            result = scenarios.concurrent_update(settings, args.row_id, level, args.hold, args.operation)
        else:
            result = scenarios.replication_demo(
                settings, args.row_id, level, args.hold, args.node_down, args.operation
            )
        print_result(result)
        results.append(result)

    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    csv_path = output / f"{args.scenario}_{args.operation}_{stamp}.csv"
    json_path = output / f"{args.scenario}_{args.operation}_{stamp}.json"
    with csv_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(CSV_HEADER)
        for result in results:
            writer.writerows(result.csv_rows())
    json_path.write_text(
        json.dumps([result.as_dict() for result in results], indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    print(f"\nSaved {len(results)} run(s): {csv_path} and {json_path}")

    if not all(result.consistent for result in results):
        raise SystemExit(1)  # useful in CI or a shell loop: a failed case gives a non-zero exit code


if __name__ == "__main__":
    main()
