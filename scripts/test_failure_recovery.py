"""Step 5 Automated Failure & Recovery Test Suite for MCO2.

Exercises all 4 global failure and recovery cases across >= 3 trials each
under concurrent read/write traffic, verifying zero unhandled user-facing
errors, RECOVERING readiness gating, and eventual row convergence.

Usage (from repo root with SSH tunnel open or directly on a VM):
    python scripts/test-failure-recovery.py --trials 3
"""

from __future__ import annotations

import argparse
import getpass
import logging
import random
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
APP_DIR = REPO_ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import access  # noqa: E402
import db  # noqa: E402
import replication  # noqa: E402
import writes  # noqa: E402
from settings import Settings, load_settings  # noqa: E402

LOG_FILE = REPO_ROOT / "test_results_step4.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, mode="w", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("step5_test")

SERVER_NAMES = {
    0: "Server 0 (Hera / Central)",
    1: "Server 1 (Artemis / Sprinter)",
    2: "Server 2 (Athena / Other)",
}

SSH_HOST = "103.231.240.136"
SSH_USER = "greateststrongestbbc"
NODE_SSH_PORTS = {
    0: 20160,
    1: 20161,
    2: 20162,
}


@dataclass
class LoadStats:
    reads_ok: int = 0
    writes_ok: int = 0
    edit_conflicts: int = 0
    errors: list[str] = None

    def __post_init__(self) -> None:
        if self.errors is None:
            self.errors = []


def control_postgres(server_id: int, action: str, sudo_password: str) -> None:
    """Stop or start PostgreSQL on the target node via SSH using sudo -S."""
    assert action in ("stop", "start")
    port = NODE_SSH_PORTS[server_id]
    cmd = [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "StrictHostKeyChecking=no",
        "-p", str(port),
        f"{SSH_USER}@{SSH_HOST}",
        f"sudo -S -p '' systemctl {action} postgresql",
    ]
    log.info("  [SSH] %s: sudo systemctl %s postgresql", SERVER_NAMES[server_id], action)
    res = subprocess.run(
        cmd,
        input=f"{sudo_password}\n",
        capture_output=True,
        text=True,
        timeout=30,
    )
    if res.returncode != 0:
        raise RuntimeError(f"SSH {action} failed on Server {server_id}: {res.stderr.strip()}")


def wait_for_pg_state(settings: Settings, server_id: int, expected_up: bool, timeout: float = 20.0) -> None:
    """Poll until ping_all reports the expected up/down state for server_id."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = {r.server_id: r.up for r in db.ping_all(settings)}
        if res.get(server_id) == expected_up:
            return
        time.sleep(0.5)
    raise TimeoutError(f"Server {server_id} did not reach up={expected_up} within {timeout}s")


def wait_for_convergence(
    settings: Settings,
    record_id: int,
    service_type: str,
    expected_delay: int,
    timeout: float = 30.0,
) -> float:
    """Trigger/wait for outbox replay and verify Central and owning fragment match."""
    start = time.time()
    deadline = start + timeout
    owner = access.fragment_for(service_type)

    while time.time() < deadline:
        replication.replay_all(settings)
        access.forget_readiness(0)
        access.forget_readiness(owner)
        if access.is_ready(settings, 0) and access.is_ready(settings, owner):
            c_row = access.read_on(settings, 0, record_id)
            f_row = access.read_on(settings, owner, record_id)
            if (
                c_row is not None
                and f_row is not None
                and c_row.stop_arrival_delay == expected_delay
                and f_row.stop_arrival_delay == expected_delay
            ):
                return round(time.time() - start, 2)
        time.sleep(0.5)

    raise AssertionError(
        f"Convergence timeout for stop_rdt_id={record_id} (expected delay={expected_delay})"
    )


def run_concurrent_load(settings: Settings, stop_event: threading.Event, seed_ids: list[int]) -> LoadStats:
    """Background worker issuing realistic reads and optimistic updates during failure/recovery."""
    stats = LoadStats()
    while not stop_event.is_set():
        target_id = random.choice(seed_ids)
        try:
            res = access.get_row(settings, target_id)
            stats.reads_ok += 1
            if res.row is not None and random.random() < 0.35:
                updated = replace(res.row, stop_arrival_delay=random.randint(1, 45))
                writes.update_row(settings, before=res.row, after=updated)
                stats.writes_ok += 1
        except writes.EditConflict:
            stats.edit_conflicts += 1
        except Exception as exc:
            stats.errors.append(f"{type(exc).__name__}: {exc}")
        time.sleep(0.15)
    return stats


def create_synthetic_records(settings: Settings) -> list[access.Service]:
    """Insert 4 dedicated test rows (2 Sprinter -> Server 1, 2 Intercity -> Server 2)."""
    created: list[access.Service] = []
    now = datetime.now(timezone.utc).replace(microsecond=0)
    for svc_type in ("Sprinter", "Intercity", "Sprinter", "Intercity"):
        w_res = writes.insert_row(
            settings,
            service_type=svc_type,
            service_company="NS",
            stop_arrival_time=now,
            stop_arrival_delay=0,
        )
        row = access.get_row(settings, w_res.stop_rdt_id).row
        assert row is not None, f"Inserted row {w_res.stop_rdt_id} could not be read back"
        created.append(row)
    replication.replay_all(settings)
    return created


def cleanup_synthetic_records(settings: Settings, record_ids: list[int]) -> None:
    """Delete synthetic test rows after the suite finishes so the dataset stays clean."""
    replication.replay_all(settings)
    for rec_id in record_ids:
        try:
            current = access.get_row(settings, rec_id).row
            if current is not None:
                writes.delete_row(settings, before=current)
        except Exception as exc:
            log.warning("Cleanup skipped for stop_rdt_id=%d: %s", rec_id, exc)
    replication.replay_all(settings)


def execute_case(
    settings: Settings,
    case_num: int,
    case_name: str,
    target_node: int,
    target_record_id: int,
    bg_ids: list[int],
    trial: int,
    sudo_password: str,
) -> None:
    """Run a single failure-and-recovery trial for one of the 4 cases."""
    log.info("=== CASE %d (%s) | Trial %d | Target: %s ===", case_num, case_name, trial, SERVER_NAMES[target_node])

    stop_event = threading.Event()
    load_result: list[LoadStats] = []

    def _worker() -> None:
        load_result.append(run_concurrent_load(settings, stop_event, bg_ids))

    worker_thread = threading.Thread(target=_worker, daemon=True)
    worker_thread.start()

    try:
        # 1. Simulate node crash
        control_postgres(target_node, "stop", sudo_password)
        wait_for_pg_state(settings, target_node, expected_up=False)
        log.info("  [DOWN] Server %d confirmed offline. Performing degraded-mode write...", target_node)

        # 2. Write to survivor node while target is down (queues in replication_log)
        marker_delay = 100 + (case_num * 10) + trial
        before_res = access.get_row(settings, target_record_id)
        assert before_res.row is not None, f"Row {target_record_id} missing on survivor"
        after_row = replace(before_res.row, stop_arrival_delay=marker_delay)

        w_res = writes.update_row(settings, before=before_res.row, after=after_row)
        assert w_res.other_copy == "pending", (
            f"Expected secondary log entry to stay 'pending' while Server {target_node} is down, got {w_res.other_copy!r}"
        )

        degraded_read = access.get_row(settings, target_record_id)
        assert degraded_read.row is not None and degraded_read.row.stop_arrival_delay == marker_delay, (
            f"Degraded-mode read mismatch for {target_record_id}"
        )
        log.info(
            "  [SURVIVOR OK] Committed on Server %d (secondary=%d status=%s), verified read delay=%d",
            w_res.primary,
            w_res.secondary,
            w_res.other_copy,
            marker_delay,
        )

        # Hold outage briefly so concurrent traffic exercises failover routing
        time.sleep(3.0)

        # 3. Restore crashed node
        control_postgres(target_node, "start", sudo_password)
        wait_for_pg_state(settings, target_node, expected_up=True)
        log.info("  [RESTARTED] Server %d PostgreSQL back online. Waiting for catch-up convergence...", target_node)

        # 4. Verify catch-up replication and readiness gating
        conv_sec = wait_for_convergence(
            settings,
            target_record_id,
            before_res.row.service_type or "Intercity",
            marker_delay,
        )
        log.info("  [CONVERGED] Server 0 & Fragment matched (delay=%d) in %.2fs", marker_delay, conv_sec)

    finally:
        stop_event.set()
        worker_thread.join(timeout=5.0)

    stats = load_result[0]
    log.info(
        "  [LOAD SUMMARY] Concurrent reads=%d, writes=%d, handled_edit_conflicts=%d, unhandled_errors=%d",
        stats.reads_ok,
        stats.writes_ok,
        stats.edit_conflicts,
        len(stats.errors),
    )
    if stats.errors:
        for err in stats.errors[:5]:
            log.error("    Load error: %s", err)
        raise AssertionError(f"Case {case_num} Trial {trial} had {len(stats.errors)} unhandled load errors")

    log.info("  [PASS] Case %d Trial %d passed cleanly.\n", case_num, trial)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Step 5 failure and recovery test suite.")
    parser.add_argument("--trials", type=int, default=3, help="Number of trials per case (default: 3)")
    parser.add_argument("--sudo-password", default=None, help="VM sudo password (prompts if omitted)")
    args = parser.parse_args()

    sudo_password = args.sudo_password or getpass.getpass("VM sudo password: ")

    settings = load_settings()
    log.info("Starting Step 5 Failure & Recovery Test Suite (%d trials per case)", args.trials)
    log.info("Logging output to %s", LOG_FILE)

    for s in (0, 1, 2):
        wait_for_pg_state(settings, s, expected_up=True, timeout=10.0)

    synth_rows = create_synthetic_records(settings)
    all_ids = [r.stop_rdt_id for r in synth_rows]
    sprinter_target, other_target, sprinter_bg, other_bg = all_ids
    log.info("Created synthetic test records: %s", all_ids)

    cases = [
        (1, "Fragment->Central Write Failover (Central Down)", 0, sprinter_target, [sprinter_bg, other_bg]),
        (2, "Central Recovery & Outbox Catch-Up", 0, other_target, [sprinter_bg, other_bg]),
        (3, "Central->Fragment Write Failover (Fragment 1 Down)", 1, sprinter_target, [other_bg]),
        (4, "Fragment 2 Recovery & Outbox Catch-Up", 2, other_target, [sprinter_bg]),
    ]

    try:
        for case_num, name, target_node, rec_id, bg_ids in cases:
            for trial in range(1, args.trials + 1):
                execute_case(settings, case_num, name, target_node, rec_id, bg_ids, trial, sudo_password)
        log.info("ALL %d TRIALS ACROSS ALL 4 CASES PASSED SUCCESSFULLY.", args.trials * len(cases))
    finally:
        log.info("Cleaning up synthetic test records %s...", all_ids)
        cleanup_synthetic_records(settings, all_ids)


if __name__ == "__main__":
    main()