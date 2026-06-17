"""
Postgres Agent Pool — Streamlit Dashboard

Demonstrates ephemeral-database-per-agent-session using a pre-warmed pool of
Snowflake Postgres instances. Each new agent session gets its own database
(< 1s) instead of waiting 3–5 min for a new instance.
"""

import threading
import time
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from orchestrator import Orchestrator
from pool_manager import InstanceState, PoolConfig, PoolManager, SessionState
from snowflake_ops import connect_snowflake
from sp_ops import (
    drop_instance_sp,
    suspend_instance_sp,
    show_instances_sp,
)

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Postgres Agent Pool",
    layout="wide",
    initial_sidebar_state="expanded",
    page_icon="🐘",
)

# ── Initialize session state ──────────────────────────────────────────────────
if "pool" not in st.session_state:
    st.session_state.pool = PoolManager(PoolConfig())
    st.session_state.orchestrator = None
    st.session_state.simulation_running = False
    st.session_state.sf_conn = None
    st.session_state.sf_lock = threading.Lock()
    st.session_state.sf_connection_name = "DEMO178"
    st.session_state.connect_error = ""

    # Auto-detect Streamlit in Snowflake (SiS) — connect automatically
    try:
        from snowflake.snowpark.context import get_active_session
        session = get_active_session()
        st.session_state.sf_conn = session.connection
    except Exception:
        pass  # Not in SiS — user will connect manually via sidebar

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.title("🐘 Agent Pool")

    # -- Snowflake connection --------------------------------------------------
    st.subheader("Snowflake Connection")

    sf_conn_name = st.text_input(
        "Connection name",
        value=st.session_state.sf_connection_name,
        help="Named connection from ~/.snowflake/connections.toml",
    )
    st.session_state.sf_connection_name = sf_conn_name

    if st.session_state.sf_conn is None:
        if st.session_state.connect_error:
            st.error(st.session_state.connect_error)
        if st.button("Connect to Snowflake", type="primary", use_container_width=True):
            st.session_state.connect_error = ""
            with st.spinner("Opening browser for authentication…"):
                try:
                    conn = connect_snowflake(sf_conn_name)
                    st.session_state.sf_conn = conn
                    st.rerun()
                except Exception as exc:
                    st.session_state.connect_error = str(exc)
                    st.rerun()
    else:
        st.success("✓ Connected to Snowflake")
        if st.button("Disconnect", use_container_width=True):
            if st.session_state.orchestrator:
                st.session_state.orchestrator.stop()
            try:
                st.session_state.sf_conn.close()
            except Exception:
                pass
            st.session_state.sf_conn = None
            st.session_state.simulation_running = False
            st.session_state.orchestrator = None
            st.rerun()

    st.divider()

    # -- Pool configuration ---------------------------------------------------
    st.subheader("Pool Configuration")

    base_instances = st.slider(
        "Base instances",
        min_value=2, max_value=10, value=2,
        key="cfg_base_instances",
        help=(
            "Minimum number of READY instances to keep alive at all times. "
            "The orchestrator provisions new instances on startup to reach this number."
        ),
    )
    instance_size = st.selectbox(
        "Instance size",
        options=["BURST_XS", "BURST_S", "BURST_M", "STANDARD_M", "STANDARD_L", "STANDARD_XL"],
        index=1,
        key="cfg_instance_size",
        help=(
            "Compute family for new instances.\n"
            "BURST_* = shared CPU (cheapest, good for demos).\n"
            "STANDARD_* = dedicated CPU (production)."
        ),
    )
    max_dbs = st.slider(
        "Max databases per instance",
        min_value=1, max_value=500, value=20,
        key="cfg_max_dbs",
        help=(
            "Soft cap on concurrent agent-session databases per instance. "
            "Hard limit is the instance's max_connections (~100 for BURST_S)."
        ),
    )

    st.divider()
    st.subheader("Auto-scaling")

    provision_pct = st.slider(
        "Provision threshold (%)",
        min_value=50, max_value=95, value=70,
        key="cfg_provision_pct",
        help=(
            "When pool utilization exceeds this percentage, "
            "provision a new Postgres instance."
        ),
    )
    decommission_pct = st.slider(
        "Decommission threshold (%)",
        min_value=5, max_value=50, value=20,
        key="cfg_decommission_pct",
        help=(
            "When utilization drops below this percentage AND "
            "ready instances > base, suspend an idle instance."
        ),
    )

    st.divider()
    st.subheader("Session Simulation")

    avg_session_secs = st.slider(
        "Avg session length (s)",
        min_value=5, max_value=300, value=30,
        key="cfg_avg_session_secs",
        help=(
            "Mean agent session duration in seconds. "
            "Actual durations are normally distributed (±30% std dev)."
        ),
    )
    sessions_per_min = st.slider(
        "Load: sessions / minute",
        min_value=0, max_value=120, value=10,
        key="cfg_sessions_per_min",
        help=(
            "Simulated arrival rate of new agent sessions "
            "(Poisson / exponential inter-arrival). Set to 0 to pause load."
        ),
    )

    # Apply config changes live to the running pool
    st.session_state.pool.update_config(
        PoolConfig(
            base_instances=base_instances,
            instance_size=instance_size,
            max_dbs_per_instance=max_dbs,
            provision_threshold=provision_pct / 100,
            decommission_threshold=decommission_pct / 100,
            avg_session_length_secs=avg_session_secs,
            sessions_per_minute=sessions_per_min,
        )
    )

    st.divider()

    # -- Simulation control ---------------------------------------------------
    sf_connected = st.session_state.sf_conn is not None

    btn_col1, btn_col2 = st.columns(2)
    with btn_col1:
        running = st.session_state.simulation_running
        sim_label = "⏹ Stop" if running else "▶ Start"
        if st.button(
            sim_label,
            use_container_width=True,
            disabled=not sf_connected,
            help=None if sf_connected else "Connect to Snowflake first",
        ):
            if not running:
                orch = Orchestrator(
                    st.session_state.pool,
                    st.session_state.sf_conn,
                    st.session_state.sf_lock,
                )
                orch.start()
                st.session_state.orchestrator = orch
                st.session_state.simulation_running = True
            else:
                st.session_state.orchestrator.stop()
                st.session_state.simulation_running = False
            st.rerun()

    with btn_col2:
        if st.button(
            "🔄 Reset",
            use_container_width=True,
            help="Clear all pool state. Does NOT drop real Snowflake Postgres instances.",
        ):
            if st.session_state.orchestrator:
                st.session_state.orchestrator.stop()
            st.session_state.pool = PoolManager(
                PoolConfig(
                    base_instances=base_instances,
                    instance_size=instance_size,
                    max_dbs_per_instance=max_dbs,
                    provision_threshold=provision_pct / 100,
                    decommission_threshold=decommission_pct / 100,
                    avg_session_length_secs=avg_session_secs,
                    sessions_per_minute=sessions_per_min,
                )
            )
            st.session_state.orchestrator = None
            st.session_state.simulation_running = False
            st.rerun()

    # Status line
    if not sf_connected:
        st.caption("Status: 🔌 Not connected")
    elif st.session_state.simulation_running:
        st.caption("Status: 🟢 Running")
    else:
        st.caption("Status: 🔴 Stopped")

    # Destroy Pool — drops all pgpool_* instances from Snowflake
    st.divider()
    st.subheader("Pool Management")
    confirm_clean = st.checkbox(
        "I understand this will suspend/drop excess instances",
        value=False,
    )
    if st.button(
        "🧹 Clean Pool",
        use_container_width=True,
        disabled=not (sf_connected and confirm_clean),
        type="primary",
        help=(
            "Keeps PGPOOL_001 and PGPOOL_002 active. "
            "Suspends up to 2 additional instances. Drops all others."
        ),
    ):
        if st.session_state.orchestrator:
            st.session_state.orchestrator.stop()
        with st.spinner("Cleaning pool…"):
            rows = show_instances_sp(
                st.session_state.sf_conn,
                st.session_state.sf_lock,
            )
            pgpool_rows = [
                r for r in rows
                if r.get("name", r.get("NAME", "")).lower().startswith("pgpool_")
            ]
            keep_active = {"PGPOOL_001", "PGPOOL_002"}
            suspended_count = 0
            actions = []
            for row in pgpool_rows:
                name = row.get("name", row.get("NAME", ""))
                state = row.get("state", row.get("STATE", "")).upper()
                if name.upper() in keep_active:
                    continue  # leave these alone
                if state == "SUSPENDED":
                    suspended_count += 1
                    continue  # already suspended
                # Active instance that needs to be suspended or dropped
                if suspended_count < 2:
                    try:
                        suspend_instance_sp(
                            st.session_state.sf_conn,
                            st.session_state.sf_lock,
                            name,
                        )
                        actions.append(f"Suspended {name}")
                        suspended_count += 1
                    except Exception as exc:
                        actions.append(f"Failed to suspend {name}: {exc}")
                else:
                    try:
                        drop_instance_sp(
                            st.session_state.sf_conn,
                            st.session_state.sf_lock,
                            name,
                        )
                        actions.append(f"Dropped {name}")
                    except Exception as exc:
                        actions.append(f"Failed to drop {name}: {exc}")
            # Now drop any suspended instances beyond 2
            suspended_rows = [
                r for r in pgpool_rows
                if r.get("state", r.get("STATE", "")).upper() == "SUSPENDED"
            ]
            for row in suspended_rows[2:]:
                name = row.get("name", row.get("NAME", ""))
                try:
                    drop_instance_sp(
                        st.session_state.sf_conn,
                        st.session_state.sf_lock,
                        name,
                    )
                    actions.append(f"Dropped suspended {name}")
                except Exception as exc:
                    actions.append(f"Failed to drop {name}: {exc}")

        st.session_state.pool = PoolManager(PoolConfig(
            base_instances=base_instances,
            instance_size=instance_size,
            max_dbs_per_instance=max_dbs,
            provision_threshold=provision_pct / 100,
            decommission_threshold=decommission_pct / 100,
            avg_session_length_secs=avg_session_secs,
            sessions_per_minute=sessions_per_min,
        ))
        st.session_state.orchestrator = None
        st.session_state.simulation_running = False
        if actions:
            st.success("\\n".join(actions))
        else:
            st.info("Pool already clean — only PGPOOL_001/002 found.")
        st.rerun()

    # Explain the key value prop
    with st.expander("How it works"):
        st.markdown(
            """
**Problem:** Snowflake Postgres instances take 3–5 min to provision —
too slow for per-agent sessions.

**Solution:** Keep a pool of always-on instances. Each agent session
gets its own *database* on an existing instance. `CREATE DATABASE`
takes **< 1 second**.

**Orchestrator rules:**
- Maintains ≥ *base instances* at all times
- Provisions a new instance when utilization > *provision threshold*
- Suspends an idle instance when utilization < *decommission threshold*
  **and** ready instances > base
            """
        )


# ── Dashboard ─────────────────────────────────────────────────────────────────

STATE_ICONS = {
    InstanceState.PROVISIONING:   "🟡",
    InstanceState.RESUMING:       "🔄",
    InstanceState.READY:          "🟢",
    InstanceState.DRAINING:       "🟠",
    InstanceState.DECOMMISSIONED: "⚫",
    InstanceState.SUSPENDED:      "🔵",
}

EVENT_ICONS = {
    "SESSION_START":           "▶",
    "SESSION_END":             "■",
    "SESSION_QUEUED":          "⏳",
    "INSTANCE_PROVISIONING":   "🔨",
    "INSTANCE_CREATED":        "✓",
    "INSTANCE_READY":          "🟢",
    "INSTANCE_DRAINING":       "🟠",
    "INSTANCE_DECOMMISSIONED": "⚫",
    "ORCHESTRATOR":            "⚙",
    "ERROR":                   "❌",
    "WARNING":                 "⚠",
}


@st.fragment(run_every=1)
def dashboard() -> None:
    """Auto-refreshing dashboard fragment (re-runs every 1 second)."""
    pool: PoolManager = st.session_state.pool
    snap = pool.get_snapshot()

    instances = snap["instances"]
    events    = snap["events"]
    config    = snap["config"]
    metrics   = snap["metrics"]

    # ── Aggregate metrics ────────────────────────────────────────────────────
    visible = {
        n: i for n, i in instances.items()
        if i["state"] != InstanceState.DECOMMISSIONED
    }
    n_ready = sum(1 for i in visible.values() if i["state"] == InstanceState.READY)
    n_prov  = sum(1 for i in visible.values() if i["state"] == InstanceState.PROVISIONING)

    all_sessions = [
        s
        for inst in instances.values()
        for s in inst["sessions"].values()
    ]
    active_sessions = [
        s for s in all_sessions
        if s["state"] in (SessionState.CONNECTING, SessionState.ACTIVE)
    ]
    total_capacity = n_ready * config.max_dbs_per_instance
    utilization = (
        len(active_sessions) / total_capacity * 100
        if total_capacity > 0 else 0.0
    )

    create_times = metrics["session_create_times"]
    avg_create_ms = sum(create_times) / len(create_times) if create_times else None

    # Latency stats from rolling window
    q_latencies = sorted(metrics["query_latencies"])
    if q_latencies:
        n_q = len(q_latencies)
        lat_p50 = q_latencies[int(n_q * 0.50)]
        lat_p95 = q_latencies[min(int(n_q * 0.95), n_q - 1)]
        lat_avg = sum(q_latencies) / n_q
    else:
        lat_p50 = lat_p95 = lat_avg = None

    # ── Top metrics row ──────────────────────────────────────────────────────
    m1, m2, m3, m4, m5 = st.columns(5)
    with m1:
        delta = f"+{n_prov} provisioning" if n_prov else None
        st.metric("Ready Instances", n_ready, delta=delta, delta_color="off")
    with m2:
        st.metric("Active Sessions", len(active_sessions))
    with m3:
        st.metric(
            "Pool Utilization",
            f"{utilization:.1f}%",
            delta=(
                f"▲ >{config.provision_threshold*100:.0f}% provisions  "
                f"▼ <{config.decommission_threshold*100:.0f}% decommissions"
            ),
            delta_color="off",
        )
    with m4:
        st.metric(
            "Total Capacity",
            total_capacity,
            delta=f"{config.max_dbs_per_instance} DBs × {n_ready} instances",
            delta_color="off",
        )
    with m5:
        if avg_create_ms is not None:
            st.metric(
                "Avg DB Create",
                f"{avg_create_ms:.0f} ms",
                help="Time from session request → database ready. Target: < 1 000 ms.",
            )
        else:
            st.metric("Avg DB Create", "—", help="No sessions yet.")

    # ── Performance metrics row ───────────────────────────────────────────────
    p1, p2, p3, p4, p5 = st.columns(5)
    with p1:
        if lat_avg is not None:
            st.metric(
                "Query Latency (avg)",
                f"{lat_avg:.0f} ms",
                help="Average time for a read/write query batch across all sessions.",
            )
        else:
            st.metric("Query Latency (avg)", "—")
    with p2:
        if lat_p50 is not None:
            st.metric(
                "Query Latency (p50)",
                f"{lat_p50:.0f} ms",
                help="Median query batch latency (rolling 200 samples).",
            )
        else:
            st.metric("Query Latency (p50)", "—")
    with p3:
        if lat_p95 is not None:
            st.metric(
                "Query Latency (p95)",
                f"{lat_p95:.0f} ms",
                help=(
                    "95th-percentile query latency. "
                    "If this climbs as sessions increase, your max DBs/instance is too high."
                ),
            )
        else:
            st.metric("Query Latency (p95)", "—")
    with p4:
        total_queries = sum(
            s["queries_run"]
            for inst in instances.values()
            for s in inst["sessions"].values()
        )
        st.metric("Total Queries Run", f"{total_queries:,}")
    with p5:
        # Rolling QPS: count of completed query batches in last 30 s / 30
        batch_times = metrics.get("query_batch_times", [])
        now_ts = time.time()
        recent = sum(1 for t in batch_times if now_ts - t <= 30)
        qps = recent / 30.0
        st.metric(
            "Queries/sec (30s)",
            f"{qps:.1f}",
            help="Rolling query throughput: batches completed in the last 30 seconds ÷ 30.",
        )

    # ── Instance pool grid ───────────────────────────────────────────────────
    st.subheader("Instance Pool")

    if not visible:
        if not st.session_state.sf_conn:
            st.info("Connect to Snowflake in the sidebar, then press **▶ Start**.")
        elif not st.session_state.simulation_running:
            st.info(
                "Press **▶ Start** to begin. The orchestrator will provision "
                f"**{config.base_instances}** baseline instance(s) automatically."
            )
        else:
            st.info("Provisioning first instance… this takes 3–5 minutes.")
    else:
        n_cols = min(len(visible), 4)
        cols = st.columns(n_cols)
        now = time.time()

        for idx, (name, inst) in enumerate(visible.items()):
            col = cols[idx % n_cols]
            with col:
                state: InstanceState = inst["state"]
                icon = STATE_ICONS.get(state, "⚪")
                active = inst["active_count"]
                cap = config.max_dbs_per_instance

                with st.container(border=True):
                    st.markdown(f"**{icon} {name}**")
                    st.caption(f"{state} · {inst['compute_family']}")

                    if state == InstanceState.READY:
                        pct = min(active / cap, 1.0) if cap > 0 else 0.0
                        st.progress(pct, text=f"{active}/{cap} sessions")
                    elif state == InstanceState.PROVISIONING:
                        elapsed_s = now - inst["provisioned_at"]
                        st.caption(f"Provisioning… {elapsed_s/60:.1f} min elapsed")
                        st.progress(
                            min(elapsed_s / 300, 0.95),
                            text="waiting for READY (≈3–5 min)",
                        )
                    else:
                        st.caption(str(state))

                    # Show up to 4 active sessions
                    shown = sorted(
                        inst["sessions"].values(),
                        key=lambda s: s["started_at"],
                        reverse=True,
                    )[:4]
                    for sess in shown:
                        age = now - sess["started_at"]
                        target = sess["target_duration"]
                        sess_icon = (
                            "⚡" if sess["state"] == SessionState.ACTIVE else "🔌"
                        )
                        connect_str = (
                            f" · {sess['connect_time_ms']:.0f}ms"
                            if sess["connect_time_ms"] > 0 else ""
                        )
                        st.caption(
                            f"{sess_icon} `{sess['session_id'][:8]}` "
                            f"{age:.0f}/{target:.0f}s · "
                            f"{sess['queries_run']} qry"
                            f"{connect_str}"
                        )

    # ── Charts ───────────────────────────────────────────────────────────────
    ts_list = metrics["timestamps"]
    if len(ts_list) >= 2:
        st.subheader("Live Metrics")
        chart_col1, chart_col2 = st.columns(2)
        ts_dt = [datetime.fromtimestamp(t) for t in ts_list]

        with chart_col1:
            fig = go.Figure()
            fig.add_trace(
                go.Scatter(
                    x=ts_dt,
                    y=metrics["utilization"],
                    name="Utilization %",
                    fill="tozeroy",
                    line=dict(color="#1f77b4"),
                )
            )
            fig.add_hline(
                y=config.provision_threshold * 100,
                line_dash="dash",
                line_color="orange",
                annotation_text=f"Provision ({config.provision_threshold*100:.0f}%)",
                annotation_position="top right",
            )
            fig.add_hline(
                y=config.decommission_threshold * 100,
                line_dash="dash",
                line_color="royalblue",
                annotation_text=f"Decommission ({config.decommission_threshold*100:.0f}%)",
                annotation_position="bottom right",
            )
            fig.update_layout(
                title="Pool Utilization",
                yaxis=dict(range=[0, 105], title="%"),
                height=280,
                margin=dict(l=0, r=10, t=36, b=0),
                showlegend=False,
            )
            st.plotly_chart(fig, use_container_width=True)

        with chart_col2:
            fig2 = go.Figure()
            fig2.add_trace(
                go.Scatter(
                    x=ts_dt,
                    y=metrics["active_sessions"],
                    name="Active Sessions",
                    fill="tozeroy",
                    line=dict(color="#2ca02c"),
                )
            )
            fig2.add_trace(
                go.Scatter(
                    x=ts_dt,
                    y=metrics["active_instances"],
                    name="Ready Instances",
                    line=dict(color="#ff7f0e", dash="dash"),
                )
            )
            fig2.update_layout(
                title="Sessions & Instances",
                height=280,
                margin=dict(l=0, r=10, t=36, b=0),
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(fig2, use_container_width=True)

        # ── Per-instance query latency charts (row 2) ────────────────────────
        inst_latencies        = metrics["instance_latencies"]
        inst_server_latencies = metrics.get("instance_server_latencies", {})
        inst_backends         = metrics.get("instance_active_backends", {})
        ready_insts = [
            n for n, i in instances.items() if i["state"] == InstanceState.READY
        ]
        has_data = any(
            n in inst_latencies and len(inst_latencies[n]) >= 2
            for n in ready_insts
        )

        if has_data:
            st.subheader("Query Latency per Instance")
            INST_COLORS = [
                "#1f77b4", "#2ca02c", "#ff7f0e",
                "#9467bd", "#8c564b", "#e377c2",
            ]
            n_inst_cols = min(max(len(ready_insts), 1), 3)
            inst_cols = st.columns(n_inst_cols)

            for idx, name in enumerate(ready_insts):
                col = inst_cols[idx % n_inst_cols]
                samples = inst_latencies.get(name, [])

                with col:
                    if len(samples) >= 2:
                        # Wall latency series
                        ts_vals  = [datetime.fromtimestamp(t) for t, _ in samples]
                        lat_vals = [v for _, v in samples]

                        # Server-side latency series (true Postgres execution time)
                        sv_samples = inst_server_latencies.get(name, [])
                        sv_ts   = [datetime.fromtimestamp(t) for t, _ in sv_samples]
                        sv_vals = [v for _, v in sv_samples]

                        # 5-point rolling average for wall latency
                        window = 5
                        avg_vals = [
                            sum(lat_vals[max(0, i - window + 1): i + 1])
                            / len(lat_vals[max(0, i - window + 1): i + 1])
                            for i in range(len(lat_vals))
                        ]

                        active = instances[name]["active_count"]
                        sorted_lat = sorted(lat_vals)
                        n_s = len(sorted_lat)
                        p50 = sorted_lat[n_s // 2]
                        p95 = sorted_lat[min(int(n_s * 0.95), n_s - 1)]
                        color = INST_COLORS[idx % len(INST_COLORS)]

                        # Server p50 (if available) for title annotation
                        sv_p50_str = ""
                        if sv_vals:
                            sorted_sv = sorted(sv_vals)
                            sv_p50 = sorted_sv[len(sorted_sv) // 2]
                            sv_p50_str = f" · srv p50 {sv_p50:.0f} ms"

                        fig = go.Figure()

                        # ── Wall latency (left y-axis) ────────────────────
                        fig.add_trace(go.Scatter(
                            x=ts_vals, y=lat_vals,
                            mode="markers",
                            marker=dict(size=4, color=color, opacity=0.25),
                            name="wall latency",
                            showlegend=True,
                        ))
                        fig.add_trace(go.Scatter(
                            x=ts_vals, y=avg_vals,
                            mode="lines",
                            line=dict(color=color, width=2),
                            name="wall avg",
                            showlegend=False,
                        ))

                        # ── Server latency (green dotted line) ────────────
                        if sv_vals:
                            fig.add_trace(go.Scatter(
                                x=sv_ts, y=sv_vals,
                                mode="lines",
                                line=dict(color="#2ca02c", width=2, dash="dot"),
                                name="server latency",
                                showlegend=True,
                            ))

                        fig.update_layout(
                            title=(
                                f"{name} · {active} sessions "
                                f"· wall p50 {p50:.0f} ms{sv_p50_str} · p95 {p95:.0f} ms"
                            ),
                            yaxis=dict(title="latency (ms)"),
                            legend=dict(
                                orientation="h",
                                yanchor="bottom", y=1.02,
                                xanchor="right", x=1,
                            ),
                            height=270,
                            margin=dict(l=0, r=10, t=48, b=0),
                        )
                        st.plotly_chart(fig, use_container_width=True)
                    else:
                        st.caption(f"{name}: waiting for data…")
        else:
            if ready_insts:
                st.info("Per-instance latency charts appear once sessions start running.")

    # ── Event log ────────────────────────────────────────────────────────────
    st.subheader("Event Log")
    if events:
        rows = []
        for ev in events[:40]:
            icon = EVENT_ICONS.get(ev.event_type, "•")
            rows.append(
                {
                    "Time":     datetime.fromtimestamp(ev.timestamp).strftime("%H:%M:%S"),
                    "":         icon,
                    "Type":     ev.event_type,
                    "Instance": ev.instance_name or "—",
                    "Message":  ev.message,
                }
            )
        st.dataframe(
            pd.DataFrame(rows),
            hide_index=True,
            use_container_width=True,
            column_config={
                "":         st.column_config.TextColumn(width="small"),
                "Time":     st.column_config.TextColumn(width="small"),
                "Type":     st.column_config.TextColumn(width="medium"),
                "Instance": st.column_config.TextColumn(width="small"),
            },
        )
    else:
        st.caption("No events yet — start the simulation to see activity here.")


# ── Render ────────────────────────────────────────────────────────────────────
st.title("Postgres Agent Pool")
st.caption(
    "Ephemeral databases for agent sessions — sub-second connection via pre-warmed instances."
)
dashboard()
