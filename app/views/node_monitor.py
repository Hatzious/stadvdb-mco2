"""Node monitor page: live cluster health, replication queues, active queries, and Step 4 verification."""

from __future__ import annotations

import socket

import streamlit as st

import access
import db
import replication
import ui

settings = ui.get_settings()
SERVER_NAMES = ui.SERVER_NAMES

st.title("Node monitor")
st.write(
    f"Connected through **{socket.gethostname()}** acting as **{SERVER_NAMES[settings.server_id]}**. "
    "Use this page alongside `sudo systemctl stop/start postgresql` on a target VM to demonstrate Step 4."
)

if st.button("Replay now", type="primary"):
    with st.spinner("Delivering all pending logs across nodes..."):
        replayed = replication.replay_all(settings)
    done = [r for r in replayed if r.applied or r.conflicts]
    for r in done:
        st.success(
            f"Server {r.source} -> Server {r.target}: applied {len(r.applied)}, conflicts {len(r.conflicts)}"
        )
    for r in replayed:
        if r.stopped:
            st.warning(f"Server {r.source} -> Server {r.target}: {r.stopped}")
    if not done and not any(r.stopped for r in replayed):
        st.info("All replication logs are already caught up.")


def _fetch_activity(server_id: int) -> tuple[list[dict], list[dict], str | None]:
    """Read active transactions and ungranted locks from one node."""
    try:
        with db.transaction(settings, server_id) as cur:
            cur.execute(
                "SELECT pid, application_name, state, wait_event_type, "
                "round(extract(epoch FROM (now() - xact_start))::numeric, 2) AS running_sec, "
                "left(query, 120) AS query "
                "FROM pg_stat_activity "
                "WHERE datname = %s AND pid <> pg_backend_pid() "
                "ORDER BY xact_start NULLS LAST",
                (settings.db_name,),
            )
            txns = [
                {
                    "PID": r[0],
                    "App": r[1],
                    "State": r[2],
                    "Wait": r[3] or "-",
                    "Duration (s)": float(r[4]) if r[4] is not None else 0.0,
                    "Query": r[5] or "",
                }
                for r in cur.fetchall()
            ]
            cur.execute("SELECT pid, locktype, mode, granted FROM pg_locks WHERE NOT granted")
            locks = [
                {"PID": r[0], "Lock Type": r[1], "Mode": r[2], "Granted": r[3]}
                for r in cur.fetchall()
            ]
        return txns, locks, None
    except db.ServerProblem as err:
        return [], [], err.reason


@st.fragment(run_every=2)
def live_cluster_panel() -> None:
    results = db.ping_all(settings)
    up_map = {r.server_id: r for r in results}

    st.subheader("1. Cluster Health & Readiness")
    status_rows = []
    for s in sorted(settings.servers):
        ping_res = up_map[s]
        if not ping_res.up:
            state_label = "DOWN"
        elif not access.is_ready(settings, s):
            state_label = "RECOVERING (skipped by router)"
        else:
            state_label = "READY"
        status_rows.append(
            {
                "Node": SERVER_NAMES[s],
                "Address": f"{settings.servers[s].host}:{settings.servers[s].port}",
                "Status": state_label,
                "Latency (ms)": ping_res.millis,
                "Detail": ping_res.detail,
            }
        )
    st.dataframe(status_rows, hide_index=True, width="stretch")

    st.subheader("2. Replication Queues (Outbox Logs)")
    st.caption(
        f"`stadvdb-replay` delivers each node's log every {replication.REPLAY_INTERVAL_SECONDS}s. "
        "Entries older than 5s mark the target node as RECOVERING until applied."
    )
    summaries, unreachable = replication.log_summaries(settings)
    if summaries:
        st.dataframe(
            [
                {
                    "Source Log": SERVER_NAMES[x.source],
                    "Target Node": SERVER_NAMES[x.target],
                    "Pending": x.pending,
                    "Conflicts": x.conflicts,
                    "Oldest Pending (NL time)": ui.show_time(x.oldest_pending) or "-",
                }
                for x in summaries
            ],
            hide_index=True,
            width="stretch",
        )
    else:
        st.info("No pending or conflicting replication entries across reachable nodes.")
    for s in unreachable:
        st.warning(f"Cannot inspect `replication_log` on {SERVER_NAMES[s]} while it is offline.")

    st.subheader("3. Active Transactions & Lock Waits")
    cols = st.columns(3)
    for idx, s in enumerate(sorted(settings.servers)):
        with cols[idx]:
            st.markdown(f"**Server {s}**")
            if not up_map[s].up:
                st.error("PostgreSQL offline")
                continue
            txns, locks, err = _fetch_activity(s)
            if err:
                st.warning(err)
                continue
            st.caption(f"Active sessions: {len(txns)} | Blocked locks: {len(locks)}")
            if txns:
                st.dataframe(txns, hide_index=True, width="stretch")
            if locks:
                st.error("Waiting locks detected:")
                st.dataframe(locks, hide_index=True, width="stretch")


live_cluster_panel()

st.divider()
st.subheader("4. Row Convergence Verifier (Step 4 Demo Helper)")
st.caption("Inspect a specific `stop_rdt_id` directly on Central (Server 0) and its owning fragment without routing.")
check_id = st.number_input("Record ID (`stop_rdt_id`)", min_value=1, value=1, step=1)
if st.button("Compare copies across nodes"):
    comp_rows = []
    for s in sorted(settings.servers):
        try:
            row = access.read_on(settings, s, int(check_id))
            comp_rows.append(
                {
                    "Node": SERVER_NAMES[s],
                    "Reachable": "Yes",
                    "Row Present": "Yes" if row else "No",
                    "Type": row.service_type if row else "-",
                    "Company": row.service_company if row else "-",
                    "Delay (min)": row.stop_arrival_delay if row else "-",
                }
            )
        except db.ServerProblem as err:
            comp_rows.append(
                {
                    "Node": SERVER_NAMES[s],
                    "Reachable": f"No ({err.reason})",
                    "Row Present": "-",
                    "Type": "-",
                    "Company": "-",
                    "Delay (min)": "-",
                }
            )
    st.dataframe(comp_rows, hide_index=True, width="stretch")