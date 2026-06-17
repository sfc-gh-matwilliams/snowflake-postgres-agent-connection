"""
app_sis.py — Streamlit in Snowflake (SiS) entry point for the Postgres Agent Pool.

Differences from app.py:
  1. SSL cert dir → /tmp/pgpool_certs  (SiS has no ~/.snowflake directory)
  2. Snowflake connection is automatic via get_active_session() — no browser
     auth or connections.toml required.  The sidebar "Connect" block is skipped
     because sf_conn is already populated before app.py renders.
  3. Everything else (dashboard, charts, orchestrator) is identical to app.py.

Network policy note:
  When running in SiS, Postgres connections originate from Snowflake's internal
  egress IP range, not your laptop IP.  Before deploying, add Snowflake's egress
  IPs to the existing PGPOOL_INGRESS_RULE:

    -- Find your region's Snowflake egress IPs:
    SELECT value:host::text, value:type::text
    FROM TABLE(FLATTEN(PARSE_JSON(SYSTEM$WHITELIST())))
    WHERE value:type IN ('SNOWFLAKE_DEPLOYMENT', 'STAGE');

    -- Add them to the existing rule:
    ALTER NETWORK RULE AGENTIC_ANALYTICS_VHOL.PUBLIC.PGPOOL_INGRESS_RULE
      SET VALUE_LIST = (
        '24.90.229.156/32',      -- your laptop (for local app.py)
        '<snowflake_egress_1>/32',
        '<snowflake_egress_2>/32'
      );

Deployment:
  Upload app_sis.py, app.py, orchestrator.py, pool_manager.py,
  pg_ops.py, and snowflake_ops.py to your SiS app directory.
  Set app_sis.py as the main file.

  Required packages (add to packages list in SiS settings):
    psycopg2-binary, plotly, pandas
  (streamlit and snowflake-connector-python are pre-installed in SiS)
"""

from pathlib import Path
import threading

# ── Patch 1: redirect cert storage to /tmp ────────────────────────────────────
# SiS containers have no ~/.snowflake directory but /tmp is writable.
import snowflake_ops  # noqa: E402 — must import before streamlit touches it
_SIS_CERT_DIR = Path("/tmp/pgpool_certs")
_SIS_CERT_DIR.mkdir(parents=True, exist_ok=True)
snowflake_ops.CERT_DIR = _SIS_CERT_DIR

# ── Patch 2: auto-connect before app.py initialises session state ─────────────
import streamlit as st  # noqa: E402

if "pool" not in st.session_state:
    from pool_manager import PoolConfig, PoolManager
    st.session_state.pool = PoolManager(PoolConfig())
    st.session_state.orchestrator = None
    st.session_state.simulation_running = False
    st.session_state.sf_lock = threading.Lock()
    # SiS injects the Snowflake connection automatically — no browser needed.
    try:
        st.session_state.sf_conn = snowflake_ops.connect_snowflake_sis()
    except Exception as _e:
        st.session_state.sf_conn = None
        st.error(
            f"Could not auto-connect to Snowflake: {_e}\n\n"
            "Make sure the SiS app has the correct role and warehouse."
        )

# ── Run main app ──────────────────────────────────────────────────────────────
# Because Streamlit apps are not importable modules, we exec() app.py in the
# current namespace.  The `if "pool" not in st.session_state` guard in app.py
# is already False (we set it above), so sf_conn is never overwritten with None.
# The "Connect to Snowflake" button block is skipped because sf_conn is not None.
exec(  # noqa: S102
    open(Path(__file__).parent / "app.py").read(),
    {**globals(), "__file__": str(Path(__file__).parent / "app.py")},
)
