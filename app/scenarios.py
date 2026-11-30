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
    """Two writers, started from two app copies, try to change or delete the same row.

    T2 reads its snapshot first (on the fragment copy), then T1 takes the row lock at "logged" and
    holds it until T2 is inside its write transaction. Both writers use the real writes.update_row /
    delete_row path, so the before-check decides the outcome: EditConflict at READ COMMITTED (and
    below), serialization failure (40001) at REPEATABLE READ and SERIALIZABLE.

    Writes always go to server 0 first in this design. "Two nodes" therefore means two app copies
    starting transactions (their application_name shows which); both commits serialize on the
    central primary because the fixed order is what prevents cross-server deadlocks.
    """
    first = access.read_on(settings, 0, row_id)
    if first is None:
        raise ValueError(f"Row {row_id} doesn't exist on server 0. Pick another ID.")
    fragment = access.fragment_for(first.service_type)
    servers = (0, fragment)
    events: queue.Queue[TimelineEvent] = queue.Queue()
    outcomes: dict[str, str] = {}
    copies_before = _read_copies(settings, row_id, isolation, servers)
    snapshotted = threading.Event()  # T2 has read the old value on its copy
    logged = threading.Event()       # T1 has taken the row lock
    t2_writing = threading.Event()   # T2 is inside its write transaction

    def writer(name: str, own_server_id: int, amount: int) -> None:
        own_settings = replace(settings, server_id=own_server_id)
        before = access.read_on(own_settings, own_server_id, row_id)
        if name == "T2":
            snapshotted.set()
        if before is None:
            outcomes[name] = "failed: the row was missing on this copy"
            events.put((time.time(), name, own_server_id, "error", outcomes[name]))
            return
        after = None if operation == "delete" else replace(before, stop_arrival_delay=_new_delay(before, amount))

        def report(event: db.Event) -> None:
            events.put((event.at, name, event.server_id, event.step, event.detail))
            if name == "T2" and event.step == "begin":
                t2_writing.set()
            elif name == "T1" and event.step == "logged":
                logged.set()
                # Keep the row lock until T2 is in its transaction (at most `hold` seconds), so T2
                # has to wait for this commit and can't slip in before it.
                t2_writing.wait(timeout=hold)

        if name == "T2" and not logged.wait(timeout=15):
            events.put((time.time(), name, own_server_id, "warning", "T1 never reached 'logged'"))
        try:
            if operation == "delete":
                result = writes.delete_row(own_settings, before, isolation=isolation, on_event=report)
            else:
                result = writes.update_row(own_settings, before, after, isolation=isolation, on_event=report)
        except writes.EditConflict as error:  # a subclass of db.Refused: catch it first
            outcomes[name] = f"EditConflict: {error.reason}"
            events.put((time.time(), name, getattr(error, "server_id", own_server_id), "EditConflict", error.reason))
        except db.Refused as error:
            outcomes[name] = f"Refused({error.sqlstate}): {error.reason}"
            events.put((time.time(), name, getattr(error, "server_id", own_server_id), "Refused", error.reason))
        except (db.ServerProblem, access.Unavailable) as error:
            outcomes[name] = f"{type(error).__name__}: {error}"
            events.put((time.time(), name, own_server_id, type(error).__name__, str(error)))
        else:
            outcomes[name] = f"committed on server {result.primary}; other copy {result.other_copy}"
            events.put((time.time(), name, result.primary, "result", outcomes[name]))

    # T2 reads first, while both copies still hold the old value; then T1 starts and takes the lock.
    t2 = threading.Thread(target=writer, args=("T2", fragment, 5))
    t1 = threading.Thread(target=writer, args=("T1", 0, 3))
    t2.start()
    snapshotted.wait(timeout=15)
    t1.start()
    for thread in (t2, t1):
        thread.join()

    copies_after = _read_copies(settings, row_id, isolation, servers)
    expected = "EditConflict" if isolation in db.ISOLATION_LEVELS[:2] else "Refused(40001)"
    expected_row = None if operation == "delete" else replace(first, stop_arrival_delay=_new_delay(first, 3))
    consistent = (
        outcomes["T1"].startswith("committed")
        and expected in outcomes["T2"]
        and copies_after[0] == copies_after[fragment] == expected_row
    )
    detail = (
        f"T2 expected {expected}; only T1's {operation} should survive on both copies "
        f"(no lost update). Copies converged: {copies_after[0] == copies_after[fragment]}."
    )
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
