# Postgres Agent Pool

A Streamlit app demonstrating **ephemeral-database-per-agent-session** using a pre-warmed
pool of Snowflake Postgres instances. Each new agent session gets its own isolated database
in **~5 ms** instead of waiting 3–5 minutes for a new instance to provision.

All Postgres interactions are routed through **stored procedures** running on warehouse
compute, enabling network lockdown to static Snowflake egress IPs.

---

## The Problem

AI agent frameworks need isolated, persistent storage per session. With Snowflake Postgres,
provisioning a new instance takes 3–5 minutes — too slow for real-time agent interactions.

## The Solution

Keep a pool of always-on Postgres instances. When an agent session starts, a stored procedure
creates a new **database** on an existing instance (`CREATE DATABASE` ≈ 5 ms). The pool
auto-scales by resuming suspended instances (~95s) or provisioning new ones (~4 min) when
demand increases, and suspending idle ones when demand drops.

```
Agent session arrives
        │
        ▼
  Pool has a ready       YES →  CALL run_agent_session SP
  instance with                         │
  free slots?                           ▼
        │                    SP: CREATE DATABASE (~5 ms)
       NO                    SP: Open conn + run queries (~30s)
        │                    SP: Return metrics as JSON
        ▼                               │
  Resume suspended instance (~95s)      ▼
  or provision new (~4 min)   CALL drop_session_db SP
```

### Key Performance Numbers

| Metric | Value | Notes |
|---|---|---|
| CREATE DATABASE | ~5 ms | Inside SP, via admin conn |
| Query batch latency (wall) | ~20-50 ms | Includes network round-trip within SP |
| Query batch latency (server) | ~2-5 ms | Pure Postgres execution time |
| Session conn setup | ~400-600 ms | One-time SSL handshake inside SP |
| Resume suspended instance | ~95 seconds | vs 4+ minutes for fresh provision |
| Max sessions per BURST_S | ~80-100 | Limited by `max_connections`, not CPU |

---

## Architecture

```
app.py  ──────────────────────────────────────────────────┐
  │  Streamlit UI + @st.fragment(run_every=1)              │
  │                                                        │
  ├── PoolManager (pool_manager.py)                        │
  │     Thread-safe state + rolling metrics                │
  │                                                        │
  ├── Orchestrator (orchestrator.py)                       │
  │     Background daemon thread, 2-second tick            │
  │     ├── _import_existing_instances() [parallel]        │
  │     ├── _maybe_scale_up (resume-first)                 │
  │     ├── _maybe_scale_down (suspend idle)               │
  │     ├── _check_provisioning_instances                  │
  │     ├── _maybe_generate_session (Poisson, multi/tick)  │
  │     ├── _run_session (async SP + poll)                 │
  │     └── _poll_instance_stats                           │
  │                                                        │
  └── sp_ops.py  ── CALL stored procedures ───┐            │
        All Postgres + instance lifecycle     │            │
        goes through SPs on warehouse compute │            │
                                              ▼            │
                              ┌────────────────────────┐   │
                              │  Stored Procedures     │   │
                              │  (AGENTIC_ANALYTICS_   │   │
                              │   VHOL.PUBLIC)         │   │
                              │                        │   │
                              │  run_agent_session     │   │
                              │  drop_session_db       │   │
                              │  get_pg_instance_stats │   │
                              │  create_pg_instance    │   │
                              │  rotate_pg_credentials │   │
                              │  suspend/resume/drop   │   │
                              │  show_pg_instances     │   │
                              └───────────┬────────────┘   │
                                          │ psycopg2       │
                                          ▼                │
                              ┌────────────────────────┐   │
                              │  Snowflake Postgres    │   │
                              │  Instances (BURST_S)   │   │
                              │  PGPOOL_001, 002, ...  │   │
                              └────────────────────────┘   │
                                                           ┘
```

### File Overview

| File | Purpose |
|---|---|
| `app.py` | Streamlit UI, sidebar config, live dashboard, SiS auto-detect |
| `pool_manager.py` | Thread-safe pool state, PoolConfig, rolling metrics |
| `orchestrator.py` | Background thread, session sim, scale-up/down, instance import |
| `sp_ops.py` | Python wrappers that CALL stored procedures and parse JSON results |
| `sp_setup.sql` | DDL to create all 11 permanent stored procedures |
| `snowflake_ops.py` | Snowflake connection helpers (local dev only) |
| `pg_ops_reference.py` | Reference: original psycopg2 logic (now lives inside SPs) |
| `app_sis_reference.py` | Reference: legacy SiS entry point (superseded by app.py auto-detect) |

---

## Setup: Step-by-Step

### Step 1: Create the Ingress Network Rule + Policy

Snowflake Postgres instances reject all connections by default. Create an ingress
policy that allows only Snowflake warehouse egress IPs:

```sql
-- Get your account's egress IP ranges
SELECT SYSTEM$GET_SNOWFLAKE_EGRESS_IP_RANGES();
-- Returns something like: [{"ipv4_prefix":"<x.x.x.0/24>",...}, {"ipv4_prefix":"<y.y.y.0/24>",...}]

-- Create the ingress rule using the returned CIDR ranges
CREATE OR REPLACE NETWORK RULE <your_db>.<your_schema>.PGPOOL_INGRESS_RULE
  TYPE = IPV4
  MODE = POSTGRES_INGRESS
  VALUE_LIST = ('<egress_cidr_1>', '<egress_cidr_2>');

-- Create the network policy
CREATE OR REPLACE NETWORK POLICY PGPOOL_INGRESS_POLICY
  ALLOWED_NETWORK_RULE_LIST = ('<your_db>.<your_schema>.PGPOOL_INGRESS_RULE');
```

> **Important:** The egress IPs are specific to your Snowflake account and region. Always
> call `SYSTEM$GET_SNOWFLAKE_EGRESS_IP_RANGES()` to get the correct values — do not hardcode
> IPs from another account. Note the expiry date in the response and update the rule before
> then.

This policy is attached to every Postgres instance at creation time via `pool_manager.py`:
```python
POOL_NETWORK_POLICY = "PGPOOL_INGRESS_POLICY"
```

### Step 2: Create the Egress Network Rule + Integration

Stored procedures need outbound access to Postgres instances on port 5432.
Use a wildcard to automatically cover any new instances:

```sql
-- Egress rule: allows SPs to connect to any Postgres instance in this account
-- Find your account + region suffix from any existing instance's hostname
CREATE OR REPLACE NETWORK RULE <your_db>.<your_schema>.POSTGRES_EGRESS_RULE
  TYPE = HOST_PORT
  MODE = EGRESS
  VALUE_LIST = ('*.<account_id>.<region>.aws.postgres.snowflake.app:5432');

-- External access integration (referenced by SPs that use psycopg2)
CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION POSTGRES_EGRESS_ACCESS
  ALLOWED_NETWORK_RULES = (<your_db>.<your_schema>.POSTGRES_EGRESS_RULE)
  ENABLED = TRUE;
```

The wildcard `*.<account>.<region>.aws.postgres.snowflake.app:5432` means new instances
are automatically reachable — no manual hostname additions when scaling out.

### Step 3: Create the Stored Procedures

Run `sp_setup.sql` to create all 11 permanent stored procedures:

```sql
USE SCHEMA <your_db>.<your_schema>;
-- Then execute sp_setup.sql — update the schema references at the top of the file first
```

See [Stored Procedures Reference](#stored-procedures-reference) below for details on each SP.

### Step 4: Configure the Warehouse

The SPs run on warehouse compute. For concurrent sessions, enable multi-cluster:

```sql
ALTER WAREHOUSE <your_warehouse> SET MAX_CLUSTER_COUNT = 4;
```

This auto-scales the warehouse when multiple concurrent SP calls queue up.

### Step 5: Deploy to Streamlit in Snowflake

1. **Upload files** to a SiS app:
   - `app.py` (set as main file)
   - `orchestrator.py`
   - `pool_manager.py`
   - `sp_ops.py`
   - `snowflake_ops.py` (needed for `connect_snowflake` import)

2. **pyproject.toml** dependencies:
   ```toml
   dependencies = [
       "streamlit[snowflake]",
       "plotly",
       "pandas",
       "snowflake-connector-python"
   ]
   ```
   Note: `psycopg2` is NOT needed in SiS — the SPs handle Postgres connections.

3. **No External Access Integration needed on the SiS app** — all Postgres traffic
   goes through the stored procedures, not from SiS directly.

---

## Stored Procedures Reference

All procedures are in the schema you configure in `sp_ops.py` (`_SP_SCHEMA`) and return JSON strings.

### Session Operations (use psycopg2 + POSTGRES_EGRESS_ACCESS)

| Procedure | Parameters | What It Does | Called From |
|---|---|---|---|
| `run_agent_session` | host, user, password, ssl_cert, db_name, target_duration, avg_reads, avg_writes | Creates DB, opens session conn, runs query loop for target_duration seconds, returns all metrics as JSON | `orchestrator._run_session` (async via `execute_async`) |
| `drop_session_db` | host, user, password, ssl_cert, db_name | Terminates connections + DROP DATABASE | `orchestrator._run_session` (after SP completes) |
| `get_pg_instance_stats` | host, user, password, ssl_cert | Queries `pg_stat_activity` for backend counts | `orchestrator._poll_instance_stats` |
| `drop_orphaned_session_dbs` | host, user, password, ssl_cert | Drops all `session_*` databases on an instance | Manual cleanup |

### Instance Lifecycle (Snowflake SQL only, no psycopg2)

| Procedure | Parameters | What It Does | Called From |
|---|---|---|---|
| `create_pg_instance` | name, compute_family, storage_gb, network_policy | `CREATE POSTGRES INSTANCE`, returns host + credentials + SSL cert | `orchestrator._provision_instance` |
| `rotate_pg_credentials` | name, propagation_delay | `RESET ACCESS` + wait for propagation + return new creds | `orchestrator._import_existing_instances`, `orchestrator._resume_instance` |
| `get_pg_instance_state` | name | `SHOW POSTGRES INSTANCES LIKE` → returns state string | `orchestrator._check_provisioning_instances` |
| `show_pg_instances` | (none) | `SHOW POSTGRES INSTANCES` → returns all instances as JSON | `orchestrator._import_existing_instances` |
| `suspend_pg_instance` | name | `ALTER ... SUSPEND` | `orchestrator._decommission_instance` |
| `resume_pg_instance` | name | `ALTER ... RESUME` | `orchestrator._resume_instance` |
| `drop_pg_instance` | name | `DROP POSTGRES INSTANCE` | `app.py` Clean Pool button |

### How `run_agent_session` Works (the main workload SP)

```python
# Inside the SP (runs on warehouse compute):

def run_agent_session_handler(session, p_host, p_user, p_password, p_ssl_cert,
                              p_db_name, p_target_duration, p_avg_reads, p_avg_writes):
    # 1. Open admin connection (autocommit for DDL)
    admin_conn = psycopg2.connect(host, port=5432, user, password, dbname="postgres")

    # 2. CREATE DATABASE
    admin_conn.cursor().execute(f'CREATE DATABASE "{p_db_name}"')

    # 3. Open session connection to the new database
    session_conn = psycopg2.connect(host, port=5432, user, password, dbname=p_db_name)

    # 4. Create schema (context_events table + index)
    session_conn.cursor().execute("CREATE TABLE context_events ...")

    # 5. Query loop for target_duration seconds
    while elapsed < p_target_duration:
        # Single CTE: INSERT writes + SELECT reads in one round-trip
        session_conn.cursor().execute(_AGENT_BATCH_SQL, params)
        # Record wall_ms and server_ms per batch
        time.sleep(random.uniform(0.5, 2.0))

    # 6. Return JSON with all metrics
    return json.dumps({
        "connect_ms": ...,      # CREATE DATABASE time
        "queries_run": ...,     # total query batches executed
        "total_ops": ...,       # total rows read + written
        "latency_samples": [    # per-batch latency measurements
            {"wall_ms": 23.4, "server_ms": 3.1},
            ...
        ]
    })
```

### How the Orchestrator Calls SPs

Sessions use **async query submission** for true concurrency:

```python
# orchestrator.py — _run_session (runs in its own thread)

def _run_session(self, inst_name, session_id, creds, session):
    # 1. Submit SP asynchronously — returns immediately with query_id
    query_id = run_agent_session_async(
        self._sf_conn, creds["host"], creds["user"], creds["password"],
        creds["ssl_cert_path"], session.db_name, session.target_duration,
    )

    # 2. Poll for completion every 3 seconds
    while True:
        time.sleep(3)
        result = get_async_sp_result(self._sf_conn, query_id)
        if result is not None:
            break  # SP finished

    # 3. Process metrics
    for sample in result["latency_samples"]:
        self.pool.record_query_latency(inst_name, sample["wall_ms"], sample["server_ms"])

    # 4. Drop the session database
    drop_session_db_sp(self._sf_conn, self._sf_lock, ...)

    # 5. Remove session from pool state
    self.pool.remove_session(inst_name, session_id)
```

Instance lifecycle SPs use **synchronous** calls (they're infrequent and short):

```python
# sp_ops.py — _call_sp (holds lock, serialized)
def _call_sp(conn, lock, sql) -> dict:
    with lock:
        cursor = conn.cursor()
        cursor.execute(sql)
        return json.loads(cursor.fetchone()[0])
```

---

## Network Security Model

```
┌─────────────────────────────────────────────────────────────┐
│  Snowflake Account                                          │
│                                                             │
│  ┌─────────────────┐         ┌──────────────────────────┐  │
│  │  SiS App        │  CALL   │  Warehouse (SE_WH)       │  │
│  │  (Streamlit)    │────────▶│  Stored Procedures       │  │
│  │                 │         │                          │  │
│  │  No direct PG   │         │  POSTGRES_EGRESS_ACCESS  │  │
│  │  access needed   │         │  *.account.postgres:5432 │  │
│  └─────────────────┘         └────────────┬─────────────┘  │
│                                           │ psycopg2        │
│                                           ▼                 │
│                              ┌──────────────────────────┐   │
│                              │  Postgres Instances      │   │
│                              │  PGPOOL_INGRESS_POLICY   │   │
│                              │                          │   │
│                              │  Ingress: 153.45.56.0/24 │   │
│                              │           153.45.67.0/24 │   │
│                              │  (Snowflake warehouse    │   │
│                              │   egress IPs only)       │   │
│                              └──────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

| Layer | What | Rule | Value |
|---|---|---|---|
| Postgres ingress | Who can connect TO Postgres | `PGPOOL_INGRESS_RULE` | `153.45.56.0/24, 153.45.67.0/24` |
| SP egress | SPs connecting OUT to Postgres | `POSTGRES_EGRESS_RULE` | `*.account.region.aws.postgres.snowflake.app:5432` |
| SiS | No direct Postgres access | — | Calls SPs only |

**Key security properties:**
- Postgres instances are unreachable from the internet
- Only Snowflake warehouse compute (with known egress IPs) can connect
- SiS app never handles Postgres credentials directly in network traffic
- Wildcard egress rule means new instances are automatically reachable (no manual updates)
- Egress IP ranges come from `SYSTEM$GET_SNOWFLAKE_EGRESS_IP_RANGES()` (check for rotation)

---

## Key Components

### 1. Pool Configuration (`pool_manager.py`)

```python
@dataclass
class PoolConfig:
    base_instances: int = 2           # minimum always-on instances
    instance_size: str = "BURST_S"    # compute family for new instances
    max_dbs_per_instance: int = 20    # soft cap per instance
    provision_threshold: float = 0.70 # scale up when utilization > 70%
    decommission_threshold: float = 0.20  # scale down when < 20%
    avg_session_length_secs: float = 30.0
    sessions_per_minute: float = 10.0
```

### 2. Startup: Parallel Instance Discovery (`orchestrator.py`)

On startup, the orchestrator imports existing instances in parallel:

```python
def _import_existing_instances(self):
    rows = show_instances_sp(self._sf_conn, self._sf_lock)

    # Phase 1: Register ALL instances immediately (prevents scale-up races)
    ready_instances = []
    for row in rows:
        if state == "READY":
            inst = InstanceRecord(name=name, state=PROVISIONING)  # placeholder
            self.pool.add_instance(inst)
            ready_instances.append(name)
        elif state == "SUSPENDED":
            inst = InstanceRecord(name=name, state=DECOMMISSIONED)
            self.pool.add_instance(inst)

    # Phase 2: Rotate credentials in parallel (all ~15s waits concurrent)
    threads = []
    for name in ready_instances:
        t = Thread(target=_rotate_one, args=(name,))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()  # ~15s total regardless of instance count
```

### 3. Session Generation (Poisson Process)

Sessions arrive according to a Poisson process. Multiple sessions can spawn per tick:

```python
def _maybe_generate_session(self, config):
    # Generate ALL sessions whose arrival time has passed
    while now >= self._next_session_at and sessions_spawned < max_per_tick:
        self._start_session(config)
        self._next_session_at += random.expovariate(rate_per_sec)
```

### 4. Agent Query Workload (inside `run_agent_session` SP)

Schema mirrors a real Cortex Agent session context store:

```sql
CREATE TABLE context_events (
    event_id   TEXT PRIMARY KEY,
    thread_id  TEXT NOT NULL,
    event_type TEXT NOT NULL,  -- 'tool_call', 'tool_result', 'llm_response'
    payload    TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_ctx_thread ON context_events (thread_id, created_at DESC);
```

Each query batch is a single CTE — one network round-trip:

```sql
WITH
  writes AS (
    INSERT INTO context_events (event_id, thread_id, event_type, payload)
    SELECT md5(random()::text || g::text), $thread_id,
           CASE (g % 3) WHEN 0 THEN 'tool_call'
                        WHEN 1 THEN 'tool_result' ELSE 'llm_response' END,
           jsonb_build_object('step', g, 'content', md5(random()::text),
                              'tokens', (50 + (random()*450)::int))::text
    FROM generate_series(1, $n_writes) AS g
    RETURNING event_id
  ),
  context_read AS (
    SELECT event_id, event_type FROM context_events
    WHERE thread_id = $thread_id ORDER BY created_at DESC LIMIT $n_reads
  )
SELECT (SELECT count(*) FROM writes), (SELECT count(*) FROM context_read)
```

---

## Dashboard

Auto-refreshes every 1 second via `@st.fragment(run_every=1)`.

### Metric Cards

| Metric | Description |
|---|---|
| Ready Instances | Count of READY instances |
| Active Sessions | Currently ACTIVE sessions |
| Pool Utilization | active / (ready x max_dbs_per_instance) |
| Avg DB Create | Mean CREATE DATABASE time (target: < 10 ms) |
| Query Latency | Rolling wall-clock latency (p50/p95) |
| Queries/sec | Rolling 30s throughput |

### Per-Instance Latency Charts

- **Blue scatter**: wall latency (includes network round-trip)
- **Green dotted**: server-side latency (pure Postgres execution)
- Gap between them = network overhead

---

## Databricks Lakebase Comparison

| Factor | Snowflake Pool (this app) | Databricks Lakebase |
|---|---|---|
| Session startup | `CREATE DATABASE` ~5 ms | Branch creation + compute wake: seconds |
| Idle cost | Always-on instances billed 24/7 | Scale-to-zero |
| Session isolation | Separate empty database | Isolated branch with parent data |
| Cost model | N instances x hours | Pay per CU-second used |
| Network security | SP-proxied, locked-down ingress | Platform-managed |

See `cost_calculator.md` for detailed pricing comparison.

---

## Snowflake Postgres DDL Reference

```sql
CREATE POSTGRES INSTANCE pgpool_001
  COMPUTE_FAMILY = 'BURST_S'
  STORAGE_SIZE_GB = 10
  NETWORK_POLICY = 'PGPOOL_INGRESS_POLICY'
  AUTHENTICATION_AUTHORITY = POSTGRES;

ALTER POSTGRES INSTANCE pgpool_001 RESET ACCESS FOR 'snowflake_admin';
ALTER POSTGRES INSTANCE pgpool_001 RESUME;
ALTER POSTGRES INSTANCE pgpool_001 SUSPEND;
DROP POSTGRES INSTANCE pgpool_001;

SHOW POSTGRES INSTANCES;
DESCRIBE POSTGRES INSTANCE pgpool_001;
```

---

## Compute Family Reference

| Family | CPU | Sessions | Use case |
|---|---|---|---|
| `BURST_S` | Shared, moderate | ~80-100 | Standard demo |
| `BURST_M` | Shared, higher | ~100-150 | Medium workloads |
| `STANDARD_M` | Dedicated | ~200+ | Production |
| `STANDARD_L` | Dedicated, larger | ~300+ | High concurrency + pg_lake |

---

## Dependencies

**SiS (production):**
```
streamlit[snowflake]
snowflake-connector-python>=3.0.0
plotly>=5.0.0
pandas
```

**Local development:**
```
streamlit>=1.33.0
psycopg2-binary
snowflake-connector-python>=3.0.0
plotly>=5.0.0
pandas
```
