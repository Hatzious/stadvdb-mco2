"""Simulation page: concurrency and replication cases on the three-node cluster.

Case 1: two transactions read the same row at the same time, one pinned to server 0 and one to
the fragment holding the row. Each reads twice with a pause in between, inside one transaction.

Case 2: one transaction writes the row while two others read it. The writer sleeps at "logged"
(holding the row lock before COMMIT) and again at "delivering" (holding the replication entry),
so the timeline shows both the isolation-level behaviour on the writer's server and the brief
replication lag on the fragment. See docs/handoff.md sections 3 and 4.

Case 3: two app-node writers contend on server 0 and verify the winner on both copies.

Worker threads only put events on a queue; every st.* call stays in the main thread.
"""

from __future__ import annotations

import csv
import io
import queue
import threading
import time
from dataclasses import dataclass, replace

import streamlit as st

import access
import db
import scenarios
import ui
import writes
from settings import Settings

READ_SQL = "SELECT service_type, stop_arrival_delay FROM services WHERE stop_rdt_id = %s"
START_GAP_SECONDS = 0.3  # start each next transaction shortly after the previous one

# Case 2 timings: the readers sleep a little longer than the writer's hold, so their second read
# lands after COMMIT but (on the fragment) before delivery applies the entry.
SAME_SERVER_READ_GAP = 0.6
FRAGMENT_READ_GAP = 0.3


@dataclass(frozen=True)
class Reading:
    """What one of the concurrent transactions saw."""

    name: str
    server_id: int
    values: tuple[object | None, ...]  # the (type, delay) pair from each of its two reads
    outcome: str  # "same value in both reads", "value changed", or the error
    same: bool  # whether the two reads matched (expected in Case 1, not necessarily in Case 2)
    ok: bool  # whether the transaction finished without an error


@dataclass(frozen=True)
class WriteOutcome:
    """What happened to the transaction that wrote the row."""

    name: str
    server_id: int
    detail: str
    ok: bool


@dataclass(frozen=True)
class Run:
    """One recorded run, kept in session state for the report."""

    case: int
    level: str
    row_id: int
    fragment: int
    timeline: list[tuple[float, str, int, str, str]]  # time, transaction, server, step, detail
    readings: list[Reading]
    copies: dict[int, access.Service | None]
    error: str = ""
    writer: WriteOutcome | None = None
    lag_seen: bool = False
    concurrent_result: scenarios.ScenarioResult | None = None

    @property
    def consistent(self) -> bool:
        """The run finished cleanly and the two physical copies ended up equal."""
        if self.concurrent_result is not None:
            return self.concurrent_result.consistent
        if self.error or any(not reading.ok for reading in self.readings):
            return False
        copies = list(self.copies.values())
        if self.case == 1:
            if any(not reading.same for reading in self.readings):
                return False
            return len(copies) == 2 and all(copy is not None for copy in copies) and copies[0] == copies[1]
        if self.writer is None or not self.writer.ok:
            return False
        # For a delete both copies should be None; for an update they should hold the same row.
        return len(copies) == 2 and copies[0] == copies[1]


def _describe(value: tuple[object | None, ...] | None) -> str:
    """A read result as one line of timeline detail."""
    if value is None:
        return "row not present on this server"
    service_type, delay = value
    shown_delay = "(none)" if delay is None else f"{delay} min"
    return f"type={service_type or '(none)'}, delay={shown_delay}"


def _read_twice(
    settings: Settings,
    server_id: int,
    row_id: int,
    level: str,
    pause: float,
    name: str,
    events: queue.Queue[tuple[float, str, int, str, str]],
) -> Reading:
    """One transaction: read, pause, read again. Events go to the queue, never to Streamlit."""

    def report(event: db.Event) -> None:
        events.put((event.at, name, event.server_id, event.step, event.detail))

    values: list[tuple[object | None, ...]] = []
    try:
        with db.transaction(settings, server_id=server_id, isolation=level, on_event=report) as cur:
            for number in (1, 2):
                cur.execute(READ_SQL, (row_id,))
                row = cur.fetchone()
                value = (row[0], row[1]) if row else None
                values.append(value)
                db.emit(report, server_id, f"read {number}", _describe(value))
                if number == 1:
                    # Hold this transaction open so the other transactions overlap it.
                    cur.execute("SELECT pg_sleep(%s)", (pause,))
    except db.ServerProblem as error:  # ServerDown or Refused belongs in the timeline
        outcome = f"{type(error).__name__}: {error}"
        events.put((time.time(), name, server_id, type(error).__name__, str(error)))
        return Reading(name, server_id, tuple(values), outcome, False, False)

    same = values[0] == values[1]
    outcome = "same value in both reads" if same else "value changed between the reads"
    events.put((time.time(), name, server_id, "result", outcome))
    return Reading(name, server_id, tuple(values), outcome, same, True)


def _write_with_hold(
    settings: Settings,
    operation: str,
    before: access.Service,
    after: access.Service | None,
    level: str,
    pause: float,
    name: str,
    events: queue.Queue[tuple[float, str, int, str, str]],
) -> WriteOutcome:
    """The real write path, paused at two points so the race is visible in the timeline."""

    def report(event: db.Event) -> None:
        events.put((event.at, name, event.server_id, event.step, event.detail))
        if event.step == "logged":
            # Inside the primary's transaction, right before COMMIT: the row lock stays held.
            time.sleep(pause)
        elif event.step == "delivering":
            # Inside the delivery transaction: the entry stays pending on the other copy.
            time.sleep(pause)

    try:
        if operation == "update":
            result = writes.update_row(settings, before, after, isolation=level, on_event=report)
        else:
            result = writes.delete_row(settings, before, isolation=level, on_event=report)
    except (db.ServerProblem, access.Unavailable) as error:
        step = type(error).__name__
        events.put((time.time(), name, settings.server_id, step, str(error)))
        return WriteOutcome(name, settings.server_id, f"{step}: {error}", False)

    detail = (
        f"{operation} committed on server {result.primary}; entry #{result.entry_id} "
        f"for server {result.secondary}; other copy {result.other_copy}"
    )
    events.put((time.time(), name, result.primary, "writer done", detail))
    return WriteOutcome(name, result.primary, detail, True)


def run_case1(settings: Settings, row: access.Service, level: str, pause: float) -> Run:
    """Run two readers concurrently, then compare the two physical copies of the row."""
    fragment = access.fragment_for(row.service_type)
    server_ids = (0, fragment)
    events: queue.Queue[tuple[float, str, int, str, str]] = queue.Queue()
    readings: dict[str, Reading] = {}

    def worker(name: str, server_id: int) -> None:
        readings[name] = _read_twice(settings, server_id, row.stop_rdt_id, level, pause, name, events)

    threads = [
        threading.Thread(target=worker, args=(f"T{number}", server_id))
        for number, server_id in enumerate(server_ids, 1)
    ]
    threads[0].start()
    time.sleep(START_GAP_SECONDS)
    for thread in threads[1:]:
        thread.start()
    for thread in threads:
        thread.join()

    timeline: list[tuple[float, str, int, str, str]] = []
    while not events.empty():
        timeline.append(events.get())

    copies, error = _compare_copies(settings, row.stop_rdt_id, level, server_ids)
    return Run(
        1, level, row.stop_rdt_id, fragment, sorted(timeline),
        [readings[f"T{number}"] for number in (1, 2)], copies, error,
    )


def _compare_copies(
    settings: Settings, row_id: int, level: str, server_ids: tuple[int, ...]
) -> tuple[dict[int, access.Service | None], str]:
    """Read one row directly from each copy, after the transactions have finished."""
    copies: dict[int, access.Service | None] = {}
    error = ""
    for server_id in server_ids:
        try:
            copies[server_id] = access.read_on(settings, server_id, row_id, isolation=level)
        except (db.ServerProblem, access.Unavailable) as problem:
            copies[server_id] = None
            error = f"Couldn't compare copies: {problem}"
    return copies, error


def run_case2(settings: Settings, before: access.Service, operation: str, level: str, pause: float) -> Run:
    """One writer on server 0, a reader on server 0, and a reader on the row's fragment."""
    fragment = access.fragment_for(before.service_type)
    events: queue.Queue[tuple[float, str, int, str, str]] = queue.Queue()
    writer: dict[str, WriteOutcome] = {}
    readings: dict[str, Reading] = {}
    after = None
    if operation == "update":
        after = replace(before, stop_arrival_delay=(before.stop_arrival_delay or 0) + 3)

    def write_job() -> None:
        writer["T1"] = _write_with_hold(settings, operation, before, after, level, pause, "T1", events)

    def read_job(name: str, server_id: int, gap: float) -> None:
        readings[name] = _read_twice(settings, server_id, before.stop_rdt_id, level, gap, name, events)

    threads = [
        threading.Thread(target=write_job),
        threading.Thread(target=read_job, args=("T2", 0, pause + SAME_SERVER_READ_GAP)),
        threading.Thread(target=read_job, args=("T3", fragment, pause + FRAGMENT_READ_GAP)),
    ]
    threads[0].start()
    time.sleep(START_GAP_SECONDS)
    for thread in threads[1:]:
        thread.start()
        time.sleep(START_GAP_SECONDS)
    for thread in threads:
        thread.join()

    timeline: list[tuple[float, str, int, str, str]] = []
    while not events.empty():
        timeline.append(events.get())
    timeline.sort()

    copies, error = _compare_copies(settings, before.stop_rdt_id, level, (0, fragment))

    # The fragment reader saw a lag only if its second read happened before delivery applied the entry.
    fragment_second = [at for at, name, sid, step, _ in timeline if name == "T3" and step == "read 2"]
    applied = [at for at, name, sid, step, _ in timeline if step == "applied" and sid == fragment]
    lag_seen = bool(fragment_second and applied and fragment_second[0] < applied[-1])

    return Run(
        2, level, before.stop_rdt_id, fragment, timeline,
        [readings[name] for name in ("T2", "T3")], copies, error,
        writer["T1"], lag_seen,
    )


def _runs_csv(runs: list[Run]) -> str:
    """A downloadable timeline for the report, with times relative to the first event."""
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["run", "case", "isolation_level", "row_id", "time_ms", "transaction", "server", "step", "detail"])
    for number, run in enumerate(runs, 1):
        begin = run.timeline[0][0] if run.timeline else 0.0
        for at, name, server_id, step, detail in run.timeline:
            writer.writerow([
                number, run.case, run.level, run.row_id, round((at - begin) * 1000),
                name, server_id, step, detail,
            ])
    return output.getvalue()


def _show_run(run: Run, count: int) -> None:
    """Render one stored run. Called from the main thread only."""
    st.divider()
    st.write(f"**Run {count}** — case {run.case} · {run.level} · row {run.row_id}")
    if run.concurrent_result is not None:
        result = run.concurrent_result
        operation = "Delete row" if result.name == "concurrent_delete" else "Update delay"
        st.caption(
            f"{operation}. T1 starts as {ui.SERVER_NAMES[0]}. T2 starts as {ui.SERVER_NAMES[run.fragment]}. "
            f"Both write attempts target server 0, which replicates the winning change to server {run.fragment}."
        )
        for name in ("T1", "T2"):
            st.write(f"**{name}** — {result.outcomes.get(name, 'No outcome recorded')}")
        if run.consistent:
            st.success(f"Consistent. {result.detail}")
        else:
            st.warning(f"Scenario failed. {result.detail}")
        _show_timeline(run.timeline)
        servers = (0, run.fragment)
        _show_copies("Copies before the run", result.copies_before, servers)
        _show_copies("Copies after the run", result.copies_after, servers)
        return

    details = [f"{reading.name} on {ui.SERVER_NAMES[reading.server_id]}" for reading in run.readings]
    if run.writer is not None:
        details.insert(0, f"{run.writer.name} (writer) on {ui.SERVER_NAMES.get(run.writer.server_id, '—')}")
    st.caption("Transactions: " + ", ".join(details) + f". Row owned by {ui.SERVER_NAMES[run.fragment]}.")
    if run.writer is not None:
        st.caption(f"Writer: {run.writer.detail}.")

    if run.case == 1:
        if run.consistent:
            st.success("Consistent: both readers saw the same value twice and the two copies of the row match.")
        else:
            st.warning("Not all checks passed — see the timeline and copies below.")
    else:
        if run.consistent:
            st.success("Consistent: the write committed once, no transaction failed, and the two copies converged.")
        else:
            st.warning("Not all checks passed — see the timeline and copies below.")
        if run.lag_seen:
            st.info(
                "Replication lag: the fragment reader still saw the old committed value after server 0 "
                "committed, before delivery applied the entry. That is a committed old value, not a dirty read."
            )
        st.caption(
            "Compare the two reads with the table in docs/handoff.md §4: on the writer's server, "
            "READ COMMITTED can see the new value on the second read, while REPEATABLE READ and "
            "SERIALIZABLE keep the first snapshot."
        )
    if run.error:
        st.error(run.error)

    _show_timeline(run.timeline)
    for reading in run.readings:
        st.caption(f"{reading.name} ({ui.SERVER_NAMES[reading.server_id]}): {reading.outcome}.")

    _show_copies(
        "Copies after the run", run.copies, (0, run.fragment), empty_status="Missing or unreadable"
    )


def _show_timeline(timeline: list[scenarios.TimelineEvent]) -> None:
    st.markdown("**Timeline**")
    begin = timeline[0][0] if timeline else 0.0
    st.dataframe(
        [
            {
                "Time": f"+{(at - begin) * 1000:.0f} ms",
                "Transaction": name,
                "Server": ui.SERVER_NAMES.get(server_id, f"server {server_id}"),
                "Step": step,
                "Detail": detail,
            }
            for at, name, server_id, step, detail in timeline
        ],
        hide_index=True,
        width="stretch",
    )


def _show_latest_run(runs: list[Run], case: int) -> None:
    for number, run in reversed(list(enumerate(runs, 1))):
        if run.case == case:
            _show_run(run, number)
            return


def _show_copies(
    title: str,
    copies: dict[int, access.Service | None],
    servers: tuple[int, int],
    *,
    empty_status: str = "Missing",
) -> None:
    st.markdown(f"**{title}**")
    rows = []
    for server_id in servers:
        copy = copies.get(server_id)
        if copy is not None:
            status = "Present"
        elif server_id in copies:
            status = empty_status
        else:
            status = "Unavailable"
        rows.append({
            "Server": ui.SERVER_NAMES[server_id],
            "Status": status,
            "Type": (copy.service_type or "(none)") if copy is not None else "—",
            "Delay (min)": copy.stop_arrival_delay if copy is not None else None,
        })
    st.dataframe(rows, hide_index=True, width="stretch")


# --- Page ---------------------------------------------------------------------------------------

settings = ui.get_settings()
level = ui.isolation()
state = st.session_state
state.setdefault("sim_runs", [])

st.title("Simulation")
st.caption(
    f"Isolation level for these transactions: **{level}** (set in the sidebar). "
    "Replication delivery always runs at READ COMMITTED."
)

try:
    sample = access.list_rows(settings, access.Filters(service_type=access.SPRINTER), access.Sort(), isolation=level)
    default_row_id = sample.rows[0].stop_rdt_id if sample.rows else 1
except (access.Unavailable, db.ServerProblem):
    default_row_id = 1  # the suggested ID is only a convenience; the user can type any ID

# --- Case 1: concurrent reads ------------------------------------------------------------------

st.subheader("Case 1 — concurrent reads of the same row")
st.write(
    "Two transactions read the same row at the same time: one on server 0 (which holds every row) "
    "and one on the fragment that holds the row. Each reads twice with a pause in between. "
    "Readers never block readers, so both transactions should finish and see the same committed "
    "value at every isolation level."
)

id_col, pause_col, run_col = st.columns([1, 1, 2])
row_id = id_col.number_input(
    "Demo row ID", min_value=1, value=state.get("sim_row_id", default_row_id), step=1,
    help="Pick an ID from the Records page; every row has a copy on server 0 and one fragment.",
)
pause = pause_col.number_input("Pause between reads (s)", min_value=1.0, max_value=10.0, value=3.0, step=0.5)
start_run = run_col.button("▶ Run case 1", type="primary")

if start_run:
    state["sim_row_id"] = row_id
    try:
        found = access.get_row(settings, row_id, isolation=level)
    except (access.Unavailable, db.ServerProblem) as problem:
        st.error(f"Can't look up row {row_id}: {problem}")
        st.stop()
    if found.row is None:
        st.error(f"Row {row_id} doesn't exist on any reachable server. Pick another ID from the Records page.")
        st.stop()
    with st.spinner("Running two readers at the same time..."):
        result = run_case1(settings, found.row, level, float(pause))
    state["sim_runs"].append(result)

_show_latest_run(state["sim_runs"], 1)

# --- Case 2: one writer, two readers ------------------------------------------------------------

st.divider()
st.subheader("Case 2 — one writer, two readers on the same row")
st.write(
    "T1 changes the row on server 0 and holds it open before COMMIT. T2 reads twice on server 0 "
    "(the writer's server) and T3 reads twice on the fragment holding the row. Both readers make "
    "their first read while T1 is still open, and their second read after it commits. Delivery is "
    "held briefly as well, so the fragment can show the committed old value for a moment."
)

case2_row_id = st.number_input(
    "Case 2 demo row ID", min_value=1, value=state.get("sim_row_id_2", default_row_id), step=1,
    key="case2_row_id",
    help="Pick a row from the Records page. Case 2 changes or deletes it.",
)
op_col, hold_col, run2_col = st.columns([1, 1, 2])
operation = op_col.radio("Writer's change", ["Update delay", "Delete row"], key="case2_operation")
hold = hold_col.number_input("Hold write / delivery (s)", min_value=1.0, max_value=10.0,
                             value=3.0, step=0.5, key="case2_hold")
start_run2 = run2_col.button("▶ Run case 2", type="primary")
if operation == "Delete row":
    st.caption("A delete removes the row from both copies; pick a different demo ID for the next run.")
else:
    st.caption("Each update changes the delay by +3; note the value shown before and after your run.")

if start_run2:
    state["sim_row_id_2"] = case2_row_id
    try:
        found2 = access.get_row(settings, case2_row_id, isolation=level)
    except (access.Unavailable, db.ServerProblem) as problem:
        st.error(f"Can't look up row {case2_row_id}: {problem}")
        st.stop()
    if found2.row is None:
        st.error("That row doesn't exist on any reachable server. Pick another ID from the Records page.")
        st.stop()
    with st.spinner("Running the writer and two readers at the same time..."):
        result2 = run_case2(settings, found2.row, "update" if operation == "Update delay" else "delete",
                            level, float(hold))
    state["sim_runs"].append(result2)

_show_latest_run(state["sim_runs"], 2)

st.divider()
st.subheader("Case 3 — concurrent writes to the same row")
st.write(
    "T1 starts from server 0 and T2 starts from the fragment that holds the row. "
    "Both writers use server 0's database. The winning change is then replicated to the fragment."
)
case3_row_id = st.number_input(
    "Case 3 demo row ID", min_value=1, value=default_row_id, step=1, key="case3_row_id",
    help="Use an existing demo row. The scenario writes to the configured databases.",
)
operation3 = st.radio("Both writers attempt to", ["Update delay", "Delete row"], key="case3_operation")
if operation3 == "Delete row":
    st.warning("A successful delete removes the demo row from both copies.")
else:
    st.caption("A successful run adds 3 minutes to the demo row's delay, treating a missing delay as zero.")

if st.button("▶ Run case 3", type="primary", key="run_case3"):
    try:
        with st.spinner("Running the two writers..."):
            result3 = scenarios.concurrent_update(
                settings, case3_row_id, level, operation="delete" if operation3 == "Delete row" else "update"
            )
    except (ValueError, db.ServerProblem, access.Unavailable) as error:
        st.error(str(error))
    else:
        fragment3 = next(server for server in result3.copies_before if server != 0)
        state["sim_runs"].append(Run(
            3, result3.isolation, result3.row_id, fragment3, result3.events, [], result3.copies_after,
            concurrent_result=result3,
        ))


_show_latest_run(state["sim_runs"], 3)

st.caption(f"{len(state['sim_runs'])} run(s) recorded in this session (change the isolation level and run again).")
st.download_button(
    "Download simulation runs (CSV)", data=_runs_csv(state["sim_runs"]),
    file_name="simulation_runs.csv", mime="text/csv", key="simulation_runs_csv",
)
