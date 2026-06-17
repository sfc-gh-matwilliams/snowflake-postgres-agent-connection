"""
Postgres operations for the agent pool simulation.

Design:
- Admin connection (one per instance, managed by Orchestrator) is reused for
  all CREATE DATABASE calls — no SSL handshake per session.
- Session connection (one per session, managed by _run_session thread) is kept
  open for the entire session lifetime — no SSL handshake per query batch.
- drop_session_database creates its own short-lived connection (infrequent,
  latency doesn't matter).

Query workload:
  run_session_queries() executes a single CTE that performs all reads and writes
  server-side in one round-trip. The CTE returns server-side elapsed time
  (clock_timestamp() delta), giving true Postgres execution time separate from
  WAN round-trip overhead.
"""

import time

import psycopg2
import psycopg2.extensions
import psycopg2.extras


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------

def make_conn(
    host: str,
    user: str,
    password: str,
    dbname: str = "postgres",
    ssl_cert_path: str = "",
    autocommit: bool = False,
) -> psycopg2.extensions.connection:
    """
    Open a connection to a Snowflake Postgres instance.
    Uses sslmode=verify-ca when a CA cert is available, otherwise sslmode=require.
    """
    kwargs: dict = dict(
        host=host,
        port=5432,
        user=user,
        password=password,
        dbname=dbname,
        connect_timeout=10,
    )
    if ssl_cert_path:
        kwargs["sslmode"] = "verify-ca"
        kwargs["sslrootcert"] = ssl_cert_path
    else:
        kwargs["sslmode"] = "require"

    conn = psycopg2.connect(**kwargs)
    if autocommit:
        conn.autocommit = True
    return conn


def make_admin_conn(
    host: str, user: str, password: str, ssl_cert_path: str = ""
) -> psycopg2.extensions.connection:
    """
    Open a persistent admin connection used for CREATE / DROP DATABASE.
    autocommit=True because DDL on databases must run outside a transaction.
    """
    return make_conn(host, user, password, dbname="postgres",
                     ssl_cert_path=ssl_cert_path, autocommit=True)


def is_conn_alive(conn: psycopg2.extensions.connection) -> bool:
    """Quick liveness check — returns False if the connection is closed/broken."""
    if conn is None or conn.closed:
        return False
    try:
        conn.cursor().execute("SELECT 1")
        return True
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Session database lifecycle
# ---------------------------------------------------------------------------

def create_session_database(
    admin_conn: psycopg2.extensions.connection,
    db_name: str,
) -> float:
    """
    Create a session database using an existing (persistent) admin connection.
    No new SSL handshake — the cost is just the CREATE DATABASE round-trip.
    Returns elapsed time in ms.
    """
    t0 = time.monotonic()
    with admin_conn.cursor() as cur:
        cur.execute(f'CREATE DATABASE "{db_name}"')
    return (time.monotonic() - t0) * 1000


def create_session_conn(
    host: str,
    user: str,
    password: str,
    db_name: str,
    ssl_cert_path: str = "",
) -> psycopg2.extensions.connection:
    """
    Open a persistent connection to a session database and set up the schema.

    Schema mirrors a real Cortex Agent session context store:
      context_events(event_id, thread_id, event_type, payload, created_at)

    Called once per session — this is the only new SSL handshake per session.
    Returns the open connection; caller is responsible for closing it.
    """
    conn = make_conn(host, user, password, dbname=db_name,
                     ssl_cert_path=ssl_cert_path)
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS context_events (
                event_id   TEXT        PRIMARY KEY,
                thread_id  TEXT        NOT NULL,
                event_type TEXT        NOT NULL,
                payload    TEXT        NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_ctx_thread
                ON context_events (thread_id, created_at DESC)
        """)
    conn.commit()
    return conn


def drop_session_database(
    host: str,
    user: str,
    password: str,
    ssl_cert_path: str,
    db_name: str,
) -> None:
    """
    Terminate connections to a session database and drop it.
    Creates its own short-lived admin connection — this is infrequent and
    runs in a cleanup thread, so latency here doesn't matter.
    """
    conn = make_admin_conn(host, user, password, ssl_cert_path)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (db_name,),
            )
            cur.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
    finally:
        conn.close()


def drop_orphaned_session_databases(
    admin_conn: psycopg2.extensions.connection,
) -> int:
    """
    Drop all session_* databases on an instance using an existing admin connection.

    Called at startup to clean up databases left behind by sessions that
    were in-flight when the app previously stopped. Returns count dropped.
    """
    dropped = 0
    try:
        with admin_conn.cursor() as cur:
            cur.execute(
                "SELECT datname FROM pg_database "
                "WHERE datname LIKE 'session_%'"
            )
            dbs = [row[0] for row in cur.fetchall()]
            for db_name in dbs:
                try:
                    cur.execute(
                        "SELECT pg_terminate_backend(pid) "
                        "FROM pg_stat_activity "
                        "WHERE datname = %s AND pid <> pg_backend_pid()",
                        (db_name,),
                    )
                    cur.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
                    dropped += 1
                except Exception:
                    pass
    except Exception:
        pass
    return dropped


# ---------------------------------------------------------------------------
# Simulated agent workload — single-CTE, one round-trip per batch
# ---------------------------------------------------------------------------

_AGENT_BATCH_SQL = """
WITH
  writes AS (
    INSERT INTO context_events (event_id, thread_id, event_type, payload)
    SELECT
        md5(random()::text || g::text),
        %(thread_id)s,
        CASE (g %% 3)
            WHEN 0 THEN 'tool_call'
            WHEN 1 THEN 'tool_result'
            ELSE        'llm_response'
        END,
        jsonb_build_object(
            'step',    g,
            'content', md5(random()::text),
            'tokens',  (50 + (random() * 450)::int)
        )::text
    FROM generate_series(1, %(n_writes)s) AS g
    RETURNING event_id
  ),
  context_read AS (
    SELECT event_id, event_type, created_at
    FROM   context_events
    WHERE  thread_id = %(thread_id)s
    ORDER  BY created_at DESC
    LIMIT  %(n_reads)s
  )
SELECT
    (SELECT count(*) FROM writes)       AS events_written,
    (SELECT count(*) FROM context_read) AS events_read
"""


# Track thread_id per session connection (psycopg2 C-extension objects don't
# allow arbitrary attribute assignment, so we use a side dict keyed by conn id)
_conn_thread_ids: dict[int, str] = {}


def run_session_queries(
    conn: psycopg2.extensions.connection,
    n_reads: int = 10,
    n_writes: int = 3,
) -> tuple[int, float, float]:
    """
    Execute a simulated agent query batch on an already-open session connection.

    Uses a single data-modifying CTE so all work happens server-side in one
    round-trip. Returns:
        (total_ops, wall_ms, server_ms)
    where:
        wall_ms   = total elapsed time including network round-trip
        server_ms = Postgres-reported execution time (clock_timestamp() delta)

    The gap between wall_ms and server_ms is the WAN overhead.

    Workload pattern mirrors a Cortex Agent session:
        - Writes: INSERT tool_call / tool_result / llm_response events
        - Reads:  SELECT recent context for the current thread (context window load)
    """
    import uuid
    conn_id = id(conn)
    thread_id = _conn_thread_ids.get(conn_id)
    if thread_id is None:
        thread_id = uuid.uuid4().hex
        _conn_thread_ids[conn_id] = thread_id

    t0 = time.monotonic()
    with conn.cursor() as cur:
        # Get server-side start time
        cur.execute("SELECT clock_timestamp()")
        srv_start = cur.fetchone()[0]

        cur.execute(_AGENT_BATCH_SQL, {
            "thread_id": thread_id,
            "n_writes":  max(1, n_writes),
            "n_reads":   max(1, n_reads),
        })
        row = cur.fetchone()

        # Get server-side end time
        cur.execute("SELECT clock_timestamp()")
        srv_end = cur.fetchone()[0]
    conn.commit()

    wall_ms   = (time.monotonic() - t0) * 1000
    server_ms = (srv_end - srv_start).total_seconds() * 1000
    total_ops = (int(row[0]) if row else 0) + (int(row[1]) if row else 0)
    return total_ops, wall_ms, server_ms


# ---------------------------------------------------------------------------
# Instance-level monitoring
# ---------------------------------------------------------------------------

def get_instance_stats(admin_conn: psycopg2.extensions.connection) -> dict:
    """
    Query pg_stat_activity for real-time backend counts.
    Uses the existing persistent admin connection — no extra SSL handshake.
    Returns a dict with active_backends, idle_backends, idle_in_txn, total_backends.
    """
    try:
        with admin_conn.cursor() as cur:
            cur.execute("""
                SELECT
                    count(*)                                                AS total,
                    count(*) FILTER (WHERE state = 'active')               AS active,
                    count(*) FILTER (WHERE state = 'idle')                 AS idle,
                    count(*) FILTER (WHERE state = 'idle in transaction')  AS idle_in_txn
                FROM pg_stat_activity
                WHERE pid <> pg_backend_pid()
            """)
            row = cur.fetchone()
        total, active, idle, idle_in_txn = row
        return {
            "total_backends":  total       or 0,
            "active_backends": active      or 0,
            "idle_backends":   idle        or 0,
            "idle_in_txn":     idle_in_txn or 0,
            "max_conn_pct":    (active or 0) / max(total or 1, 1) * 100,
        }
    except Exception:
        return {
            "total_backends": 0, "active_backends": 0,
            "idle_backends": 0, "idle_in_txn": 0, "max_conn_pct": 0.0,
        }


def test_connection(
    host: str, user: str, password: str, ssl_cert_path: str = ""
) -> bool:
    """Ping a Postgres instance. Returns True if reachable."""
    try:
        conn = make_conn(host, user, password, ssl_cert_path=ssl_cert_path)
        conn.close()
        return True
    except Exception:
        return False
