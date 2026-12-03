"""Headless concurrency and replication scenarios for the report.

The Streamlit Simulation page is for interactive demos; this module runs the same building blocks
without Streamlit so the cases can be repeated from a shell, under every isolation level, with the
timeline saved as CSV/JSON. It never calls st.* and is safe to import from scripts/simulate.py.

Run from the repo root:  uv run python scripts/simulate.py --help
"""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import dataclass, replace

import access
import db
import replication
import writes
from settings import Settings

# time, transaction, server, step, detail — same shape as the Simulation page timeline.
TimelineEvent = tuple[float, str, int, str, str]


@dataclass(frozen=True)
class ScenarioResult:
    """One scenario run, ready to be printed or written to CSV/JSON."""

    name: str
    isolation: str
    row_id: int
    events: list[TimelineEvent]
    outcomes: dict[str, str]
    copies_before: dict[int, access.Service | None]
    copies_during: dict[int, access.Service | None]
    copies_after: dict[int, access.Service | None]
    consistent: bool
    detail: str = ""

    def csv_rows(self) -> list[list[object]]:
        """One row per timeline event, with times relative to the first event."""
        begin = self.events[0][0] if self.events else 0.0
        return [
            [
                self.name, self.isolation, self.row_id, round((at - begin) * 1000),
                name, server_id, step, detail, self.outcomes.get(name, ""), self.detail,
            ]
            for at, name, server_id, step, detail in self.events
        ]

    def as_dict(self) -> dict[str, object]:
        """A JSON-friendly summary (datetimes become ISO strings)."""
        def show(copies: dict[int, access.Service | None]) -> dict[str, object]:
            return {
                str(server_id): None if copy is None else {
                    "stop_rdt_id": copy.stop_rdt_id,
                    "service_type": copy.service_type,
                    "service_company": copy.service_company,
                    "stop_arrival_time": copy.stop_arrival_time.isoformat() if copy.stop_arrival_time else None,
                    "stop_arrival_delay": copy.stop_arrival_delay,
                }
                for server_id, copy in copies.items()
            }

        return {
            "scenario": self.name,
            "isolation": self.isolation,
            "row_id": self.row_id,
            "outcomes": self.outcomes,
            "copies_before": show(self.copies_before),
            "copies_during": show(self.copies_during),
            "copies_after": show(self.copies_after),
            "consistent": self.consistent,
            "detail": self.detail,
            "timeline": [
                {"time_ms": round((at - self.events[0][0]) * 1000) if self.events else 0,
                 "transaction": name, "server": server_id, "step": step, "detail": detail}
                for at, name, server_id, step, detail in self.events
            ],
        }


def _drain(events: queue.Queue[TimelineEvent]) -> list[TimelineEvent]:
    timeline: list[TimelineEvent] = []
    while not events.empty():
        timeline.append(events.get())
    return sorted(timeline)


def _read_copies(
    settings: Settings, row_id: int, level: str, servers: tuple[int, ...]
) -> dict[int, access.Service | None]:
    """Read one row directly from each server, with no routing."""
    copies: dict[int, access.Service | None] = {}
    for server_id in servers:
        try:
            copies[server_id] = access.read_on(settings, server_id, row_id, isolation=level)
        except (db.ServerProblem, access.Unavailable):
            copies[server_id] = None
    return copies


def _new_delay(row: access.Service, amount: int) -> int:
    return (row.stop_arrival_delay or 0) + amount


def concurrent_update(
    settings: Settings, row_id: int, isolation: str, hold: float = 3.0, operation: str = "update"
) -> ScenarioResult:
    """Run two app-node writers against the same row on the central database."""
    events: queue.Queue[TimelineEvent] = queue.Queue()
    outcomes: dict[str, str] = {}
    central_settings = replace(settings, server_id=0)
    first = access.read_on(central_settings, 0, row_id, isolation)
    if first is None:
        raise ValueError(f"Row {row_id} doesn't exist on server 0. Pick another ID.")
    events.put((time.time(), "T1", 0, "read original", f"delay={first.stop_arrival_delay}"))
    fragment = access.fragment_for(first.service_type)
    fragment_settings = replace(settings, server_id=fragment)
    second = access.read_on(fragment_settings, fragment, row_id, isolation)
    if second != first:
        raise ValueError(f"Row {row_id} differs between server 0 and server {fragment}. Use a synchronized demo row.")
    events.put((time.time(), "T2", fragment, "read original", f"delay={second.stop_arrival_delay}"))
    copies_before = {0: first, fragment: second}
    logged = threading.Event()
    snapshot_ready = threading.Barrier(2, timeout=hold)

    def wait_for_snapshot() -> None:
        try:
            snapshot_ready.wait()
        except threading.BrokenBarrierError as error:
            raise db.Refused(0, "The writers did not synchronize before the timeout.") from error

    def writer(name: str, own_settings: Settings, before: access.Service, amount: int) -> None:
        after = None if operation == "delete" else replace(before, stop_arrival_delay=_new_delay(before, amount))

        def prepare(server_id: int, cur) -> None:
            if server_id != 0:
                raise db.Refused(server_id, "Case 3 requires both writes to execute on server 0.")
            if name == "T2":
                # BEGIN alone does not establish a PostgreSQL snapshot. Read while T1 is uncommitted.
                cur.execute("SELECT stop_rdt_id FROM services WHERE stop_rdt_id = %s", (row_id,))
                if cur.fetchone() is None:
                    raise db.Refused(server_id, f"Row {row_id} disappeared before T2 acquired its snapshot.")
                events.put((time.time(), name, server_id, "snapshot acquired", f"read row {row_id} before T1 committed"))
                wait_for_snapshot()

        def report(event: db.Event) -> None:
            events.put((event.at, name, event.server_id, event.step, event.detail))
            if name == "T1" and event.step == "logged":
                logged.set()
                wait_for_snapshot()

        try:
            if name == "T2" and not logged.wait(timeout=15):
                raise db.Refused(0, "T1 did not reach the replication log before the timeout.")
            if operation == "delete":
                result = writes.delete_row(own_settings, before, isolation, report, before_change=prepare)
            else:
                result = writes.update_row(own_settings, before, after, isolation, report, before_change=prepare)
        except writes.EditConflict as error:
            outcomes[name] = f"EditConflict: {error.reason}"
            events.put((time.time(), name, error.server_id, "EditConflict", error.reason))
        except db.Refused as error:
            label = f"Refused({error.sqlstate})" if error.sqlstate else "Refused"
            outcomes[name] = f"{label}: {error.reason}"
            events.put((time.time(), name, error.server_id, label, error.reason))
        except (db.ServerProblem, access.Unavailable) as error:
            outcomes[name] = f"{type(error).__name__}: {error}"
            events.put((time.time(), name, getattr(error, "server_id", 0), type(error).__name__, str(error)))
        else:
            outcomes[name] = f"committed on server {result.primary}; other copy {result.other_copy}"
            events.put((time.time(), name, result.primary, "result", outcomes[name]))
        finally:
            # If T1 exited before taking the lock, let T2 fail promptly without executing its write.
            if name == "T1" and not logged.is_set():
                snapshot_ready.abort()
                logged.set()

    threads = (
        threading.Thread(target=writer, args=("T2", fragment_settings, second, 5)),
        threading.Thread(target=writer, args=("T1", central_settings, first, 3)),
    )
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    copies_after = {}
    verification_errors = []
    for server_id in copies_before:
        try:
            copies_after[server_id] = access.read_on(settings, server_id, row_id, isolation)
        except (db.ServerProblem, access.Unavailable) as error:
            verification_errors.append(str(error))
            events.put((time.time(), "Verification", server_id, "read failed", str(error)))

    expected = "EditConflict" if isolation in db.ISOLATION_LEVELS[:2] else "Refused(40001)"
    expected_row = None if operation == "delete" else replace(first, stop_arrival_delay=_new_delay(first, 3))
    verified = len(copies_after) == 2 and all(copy == expected_row for copy in copies_after.values())
    consistent = (
        outcomes.get("T1", "").startswith("committed on server 0;")
        and outcomes.get("T2", "").startswith(f"{expected}:")
        and verified
    )
    detail = (
        f"T2 expected {expected}. "
        + ("Both copies show T1's result." if verified else "Could not verify T1's result on both copies.")
    )
    if verification_errors:
        detail += " " + " ".join(verification_errors)
    return ScenarioResult(
        f"concurrent_{operation}", isolation, row_id, _drain(events), outcomes,
        copies_before, {}, copies_after, consistent, detail,
    )


def replication_demo(
    settings: Settings, row_id: int, isolation: str, hold: float = 3.0,
    node_down: bool = False, operation: str = "update",
) -> ScenarioResult:
    """Update or delete on the primary and watch the entry move from pending to applied.

    With node_down=True the target is marked down in this process before the write, so delivery
    is skipped and the entry stays pending; after the write the script marks it up and delivers
    it explicitly, showing recovery. No PostgreSQL service is actually stopped.
    """
    before = access.read_on(settings, 0, row_id)
    if before is None:
        raise ValueError(f"Row {row_id} doesn't exist on server 0. Pick another ID.")
    fragment = access.fragment_for(before.service_type)
    after = None if operation == "delete" else replace(before, stop_arrival_delay=_new_delay(before, 3))
    servers = (0, fragment)
    events: queue.Queue[TimelineEvent] = queue.Queue()
    delivering = threading.Event()
    committed = threading.Event()
    outcomes: dict[str, str] = {}
    copies_before = _read_copies(settings, row_id, isolation, servers)
    holder: dict[str, object] = {}

    if node_down:
        access.mark_down(fragment)
        events.put((time.time(), "T1", 0, "marked down", f"server {fragment} simulated as down"))

    def report(event: db.Event) -> None:
        events.put((event.at, "T1", event.server_id, event.step, event.detail))
        if event.step == "committed":
            committed.set()
        elif event.step == "delivering":
            delivering.set()
            time.sleep(hold)  # hold the log entry so the second copy is briefly stale

    def writer() -> None:
        try:
            if operation == "delete":
                holder["result"] = writes.delete_row(settings, before, isolation=isolation, on_event=report)
            else:
                holder["result"] = writes.update_row(settings, before, after, isolation=isolation, on_event=report)
        except (db.ServerProblem, access.Unavailable) as error:
            holder["error"] = error
            events.put((time.time(), "T1", 0, type(error).__name__, str(error)))

    thread = threading.Thread(target=writer)
    thread.start()
    # Read the "during" copies only after the primary committed: normal runs wait for delivery to
    # start (so the target is still stale), node-down runs wait for the commit (delivery is skipped).
    if node_down:
        if not committed.wait(timeout=15):
            events.put((time.time(), "T1", 0, "warning", "the write did not commit within 15 s"))
    elif not delivering.wait(timeout=15):
        events.put((time.time(), "T1", 0, "warning", "delivery did not start within 15 s"))
    copies_during = _read_copies(settings, row_id, isolation, servers)
    thread.join()

    if "error" in holder:
        outcomes["T1"] = f"{type(holder['error']).__name__}: {holder['error']}"
    else:
        result = holder["result"]
        assert isinstance(result, writes.WriteResult)
        outcomes["T1"] = (
            f"committed on server {result.primary}; entry #{result.entry_id} for server "
            f"{result.secondary}; other copy {result.other_copy}"
        )
        entry = replication.get_entry(settings, result.primary, result.entry_id)
        if entry is not None:
            events.put((time.time(), "T1", result.primary, "log status", entry.status))

        if node_down:
            access.mark_up(fragment)
            replication.deliver(settings, source=result.primary, target=result.secondary, on_event=report)

    copies_after = _read_copies(settings, row_id, isolation, servers)
    expected = None if operation == "delete" else replace(before, stop_arrival_delay=_new_delay(before, 3))
    consistent = (
        "committed" in outcomes["T1"]
        and copies_after[0] == copies_after[fragment] == expected
    )
    detail = (
        f"During the run the copies differed: {copies_during[0] != copies_during[fragment]}. "
        f"After delivery they match: {consistent}."
    )
    return ScenarioResult(
        f"replication_{operation}" if not node_down else f"replication_{operation}_node_down",
        isolation, row_id, _drain(events), outcomes,
        copies_before, copies_during, copies_after, consistent, detail,
    )
