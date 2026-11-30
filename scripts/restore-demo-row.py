#!/usr/bin/env python3
"""Restore a simulation demo row to the values it had before the first scenario run.

The simulation saves each run's `copies_before` in data/simulation/*.json. This script reads the
earliest run for the given ID, then either updates the row back (if it still exists) or reinserts it
with the same ID and delivers it to its fragment (if the delete scenario removed it).

    uv run python scripts/restore-demo-row.py --row-id 49227555
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))

import access  # noqa: E402
import db  # noqa: E402
import replication  # noqa: E402
import writes  # noqa: E402
from settings import load_settings  # noqa: E402


def original_row(row_id: int) -> access.Service | None:
    """The row as recorded before the first simulation run, or None if there's no record."""
    folder = ROOT / "data" / "simulation"
    for path in sorted(folder.glob("concurrent-update_update_*.json")):
        for run in json.loads(path.read_text(encoding="utf-8")):
            if run.get("row_id") != row_id:
                continue
            values = run.get("copies_before", {}).get("0")
            if values is None:
                continue
            return access.Service(
                values["stop_rdt_id"],
                values["service_type"],
                values["service_company"],
                datetime.fromisoformat(values["stop_arrival_time"]) if values["stop_arrival_time"] else None,
                values["stop_arrival_delay"],
            )
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--row-id", type=int, required=True, help="the demo row to restore")
    args = parser.parse_args()

    settings = load_settings()
    row = original_row(args.row_id)
    if row is None:
        raise SystemExit(f"No saved 'copies_before' for row {args.row_id} in data/simulation/. Nothing to restore.")

    current = access.read_on(settings, 0, args.row_id)
    if current == row:
        print(f"Row {args.row_id} is already at its original values: {row}")
        return

    fragment = access.fragment_for(row.service_type)
    if current is not None:
        result = writes.update_row(settings, current, row)
        print(f"Restored row {args.row_id} via update on server {result.primary}; other copy {result.other_copy}.")
        return

    # The row was deleted: put it back with the same ID, using the app's log + delivery path.
    with db.transaction(settings, 0) as cur:
        cur.execute(
            "INSERT INTO services (stop_rdt_id, service_type, service_company, stop_arrival_time, stop_arrival_delay)"
            " VALUES (%s, %s, %s, %s, %s)",
            (row.stop_rdt_id, row.service_type, row.service_company, row.stop_arrival_time, row.stop_arrival_delay),
        )
        cur.execute(replication.INSERT_LOG_ENTRY, replication.log_entry_values(fragment, "insert", None, row))
        entry_id = cur.fetchone()[0]
    delivery = replication.deliver(settings, source=0, target=fragment)
    print(
        f"Reinserted row {args.row_id} on server 0 with log entry #{entry_id}; "
        f"server {fragment} status: {delivery.status_of(entry_id)}."
    )
    print(f"Restored values: {row}")


if __name__ == "__main__":
    main()
