-- ============================================================================
-- Postgres Agent Pool — Stored Procedure Setup
-- ============================================================================
-- Creates permanent stored procedures that proxy ALL Postgres traffic through
-- warehouse compute. This allows the network policy to be locked down to only
-- the warehouse's static egress IPs.
--
-- Prerequisites:
--   1. POSTGRES_EGRESS_ACCESS external access integration must exist
--   2. A warehouse must be active (these SPs run on warehouse compute)
--   3. psycopg2 must be available as a package (it is in Snowflake's Anaconda)
--
-- Usage:
--   Run this script once to create the procedures. Then the SiS app calls
--   them via CALL statements instead of connecting to Postgres directly.
-- ============================================================================

USE DATABASE AGENTIC_ANALYTICS_VHOL;
USE SCHEMA PUBLIC;

-- ============================================================================
-- SP 1: RUN_AGENT_SESSION
-- ============================================================================
-- Runs a complete agent session lifecycle:
--   1. Creates a session database
--   2. Opens a persistent connection, creates schema
--   3. Runs query loop for target_duration seconds
--   4. Returns JSON metrics
-- ============================================================================

CREATE OR REPLACE PROCEDURE run_agent_session(
    p_host STRING,
    p_user STRING,
    p_password STRING,
    p_ssl_cert STRING,
    p_db_name STRING,
    p_target_duration FLOAT,
    p_avg_reads INT,
    p_avg_writes INT
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'psycopg2')
EXTERNAL_ACCESS_INTEGRATIONS = (POSTGRES_EGRESS_ACCESS)
HANDLER = 'run_agent_session_handler'
EXECUTE AS CALLER
AS
$$
import json
import time
import random
import uuid
import os
import psycopg2


def _make_conn(host, user, password, ssl_cert, dbname="postgres", autocommit=False):
    """Open a connection to a Snowflake Postgres instance."""
    kwargs = dict(
        host=host, port=5432, user=user, password=password,
        dbname=dbname, connect_timeout=10,
    )
    if ssl_cert:
        # Write cert to temp file for psycopg2
        cert_path = f"/tmp/pg_cert_{dbname}.pem"
        with open(cert_path, "w") as f:
            f.write(ssl_cert)
        kwargs["sslmode"] = "verify-ca"
        kwargs["sslrootcert"] = cert_path
    else:
        kwargs["sslmode"] = "require"

    conn = psycopg2.connect(**kwargs)
    if autocommit:
        conn.autocommit = True
    return conn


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


def run_agent_session_handler(session, p_host, p_user, p_password, p_ssl_cert,
                              p_db_name, p_target_duration, p_avg_reads, p_avg_writes):
    """
    Complete agent session lifecycle running on warehouse compute.
    Returns JSON with all metrics.
    """
    results = {
        "db_name": p_db_name,
        "connect_ms": 0,
        "queries_run": 0,
        "total_ops": 0,
        "latency_samples": [],
        "error": None,
    }

    admin_conn = None
    session_conn = None

    try:
        # ── Step 1: CREATE DATABASE via admin connection ──────────────────
        t0 = time.monotonic()
        admin_conn = _make_conn(p_host, p_user, p_password, p_ssl_cert,
                                dbname="postgres", autocommit=True)
        with admin_conn.cursor() as cur:
            cur.execute(f'CREATE DATABASE "{p_db_name}"')
        results["connect_ms"] = (time.monotonic() - t0) * 1000

        # ── Step 2: Open session connection + create schema ───────────────
        session_conn = _make_conn(p_host, p_user, p_password, p_ssl_cert,
                                  dbname=p_db_name)
        with session_conn.cursor() as cur:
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
        session_conn.commit()

        # ── Step 3: Query loop ────────────────────────────────────────────
        thread_id = uuid.uuid4().hex
        start_time = time.monotonic()

        while (time.monotonic() - start_time) < p_target_duration:
            n_reads = random.randint(1, max(1, p_avg_reads))
            n_writes = random.randint(1, max(1, p_avg_writes))

            t_query = time.monotonic()
            with session_conn.cursor() as cur:
                # Server-side start time
                cur.execute("SELECT clock_timestamp()")
                srv_start = cur.fetchone()[0]

                cur.execute(_AGENT_BATCH_SQL, {
                    "thread_id": thread_id,
                    "n_writes": max(1, n_writes),
                    "n_reads": max(1, n_reads),
                })
                row = cur.fetchone()

                # Server-side end time
                cur.execute("SELECT clock_timestamp()")
                srv_end = cur.fetchone()[0]
            session_conn.commit()

            wall_ms = (time.monotonic() - t_query) * 1000
            server_ms = (srv_end - srv_start).total_seconds() * 1000
            total_ops = (int(row[0]) if row else 0) + (int(row[1]) if row else 0)

            results["queries_run"] += 1
            results["total_ops"] += total_ops
            results["latency_samples"].append({
                "wall_ms": round(wall_ms, 2),
                "server_ms": round(server_ms, 2),
            })

            # Sleep between batches (0.5–2s)
            time.sleep(random.uniform(0.5, 2.0))

    except Exception as e:
        results["error"] = str(e)
    finally:
        if session_conn:
            try:
                session_conn.close()
            except Exception:
                pass
        if admin_conn:
            try:
                admin_conn.close()
            except Exception:
                pass

    return json.dumps(results)
$$;


-- ============================================================================
-- SP 2: DROP_SESSION_DB
-- ============================================================================
-- Terminates connections and drops a session database.
-- Called during session cleanup.
-- ============================================================================

CREATE OR REPLACE PROCEDURE drop_session_db(
    p_host STRING,
    p_user STRING,
    p_password STRING,
    p_ssl_cert STRING,
    p_db_name STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'psycopg2')
EXTERNAL_ACCESS_INTEGRATIONS = (POSTGRES_EGRESS_ACCESS)
HANDLER = 'drop_session_db_handler'
EXECUTE AS CALLER
AS
$$
import json
import psycopg2


def _make_admin_conn(host, user, password, ssl_cert):
    kwargs = dict(
        host=host, port=5432, user=user, password=password,
        dbname="postgres", connect_timeout=10,
    )
    if ssl_cert:
        cert_path = "/tmp/pg_cert_admin.pem"
        with open(cert_path, "w") as f:
            f.write(ssl_cert)
        kwargs["sslmode"] = "verify-ca"
        kwargs["sslrootcert"] = cert_path
    else:
        kwargs["sslmode"] = "require"

    conn = psycopg2.connect(**kwargs)
    conn.autocommit = True
    return conn


def drop_session_db_handler(session, p_host, p_user, p_password, p_ssl_cert, p_db_name):
    """Terminate connections and drop a session database."""
    try:
        conn = _make_admin_conn(p_host, p_user, p_password, p_ssl_cert)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(pid) "
                    "FROM pg_stat_activity "
                    "WHERE datname = %s AND pid <> pg_backend_pid()",
                    (p_db_name,),
                )
                cur.execute(f'DROP DATABASE IF EXISTS "{p_db_name}"')
        finally:
            conn.close()
        return json.dumps({"success": True, "error": None})
    except Exception as e:
        return json.dumps({"success": False, "error": str(e)})
$$;


-- ============================================================================
-- SP 3: GET_PG_INSTANCE_STATS
-- ============================================================================
-- Queries pg_stat_activity for real-time backend counts.
-- Used for CPU pressure monitoring.
-- ============================================================================

CREATE OR REPLACE PROCEDURE get_pg_instance_stats(
    p_host STRING,
    p_user STRING,
    p_password STRING,
    p_ssl_cert STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'psycopg2')
EXTERNAL_ACCESS_INTEGRATIONS = (POSTGRES_EGRESS_ACCESS)
HANDLER = 'get_pg_instance_stats_handler'
EXECUTE AS CALLER
AS
$$
import json
import psycopg2


def _make_admin_conn(host, user, password, ssl_cert):
    kwargs = dict(
        host=host, port=5432, user=user, password=password,
        dbname="postgres", connect_timeout=10,
    )
    if ssl_cert:
        cert_path = "/tmp/pg_cert_stats.pem"
        with open(cert_path, "w") as f:
            f.write(ssl_cert)
        kwargs["sslmode"] = "verify-ca"
        kwargs["sslrootcert"] = cert_path
    else:
        kwargs["sslmode"] = "require"

    conn = psycopg2.connect(**kwargs)
    conn.autocommit = True
    return conn


def get_pg_instance_stats_handler(session, p_host, p_user, p_password, p_ssl_cert):
    """Query pg_stat_activity for backend counts."""
    try:
        conn = _make_admin_conn(p_host, p_user, p_password, p_ssl_cert)
        try:
            with conn.cursor() as cur:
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
            return json.dumps({
                "total_backends": total or 0,
                "active_backends": active or 0,
                "idle_backends": idle or 0,
                "idle_in_txn": idle_in_txn or 0,
            })
        finally:
            conn.close()
    except Exception as e:
        return json.dumps({
            "total_backends": 0, "active_backends": 0,
            "idle_backends": 0, "idle_in_txn": 0,
            "error": str(e),
        })
$$;


-- ============================================================================
-- SP 4: DROP_ORPHANED_SESSION_DBS
-- ============================================================================
-- Drops all session_* databases on an instance. Used for cleanup.
-- ============================================================================

CREATE OR REPLACE PROCEDURE drop_orphaned_session_dbs(
    p_host STRING,
    p_user STRING,
    p_password STRING,
    p_ssl_cert STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'psycopg2')
EXTERNAL_ACCESS_INTEGRATIONS = (POSTGRES_EGRESS_ACCESS)
HANDLER = 'drop_orphaned_handler'
EXECUTE AS CALLER
AS
$$
import json
import psycopg2


def _make_admin_conn(host, user, password, ssl_cert):
    kwargs = dict(
        host=host, port=5432, user=user, password=password,
        dbname="postgres", connect_timeout=10,
    )
    if ssl_cert:
        cert_path = "/tmp/pg_cert_orphan.pem"
        with open(cert_path, "w") as f:
            f.write(ssl_cert)
        kwargs["sslmode"] = "verify-ca"
        kwargs["sslrootcert"] = cert_path
    else:
        kwargs["sslmode"] = "require"

    conn = psycopg2.connect(**kwargs)
    conn.autocommit = True
    return conn


def drop_orphaned_handler(session, p_host, p_user, p_password, p_ssl_cert):
    """Drop all session_* databases on an instance."""
    dropped = 0
    errors = []
    try:
        conn = _make_admin_conn(p_host, p_user, p_password, p_ssl_cert)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT datname FROM pg_database WHERE datname LIKE 'session_%'"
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
                    except Exception as e:
                        errors.append(f"{db_name}: {str(e)}")
        finally:
            conn.close()
    except Exception as e:
        errors.append(f"Connection error: {str(e)}")

    return json.dumps({"dropped": dropped, "errors": errors})
$$;


-- ============================================================================
-- SP 5: CREATE_PG_INSTANCE
-- ============================================================================
-- Creates a new Postgres instance and returns credentials.
-- Wraps the CREATE POSTGRES INSTANCE DDL.
-- ============================================================================

CREATE OR REPLACE PROCEDURE create_pg_instance(
    p_name STRING,
    p_compute_family STRING,
    p_storage_gb INT,
    p_network_policy STRING
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'create_pg_instance_handler'
EXECUTE AS CALLER
AS
$$
import json


def create_pg_instance_handler(session, p_name, p_compute_family, p_storage_gb, p_network_policy):
    """Create a new Postgres instance and return credentials."""
    try:
        network_clause = f"NETWORK_POLICY = '{p_network_policy}'" if p_network_policy else ""
        sql = f"""
            CREATE POSTGRES INSTANCE {p_name}
                COMPUTE_FAMILY = '{p_compute_family}'
                STORAGE_SIZE_GB = {p_storage_gb}
                AUTHENTICATION_AUTHORITY = POSTGRES
                {network_clause}
        """
        result = session.sql(sql).collect()
        if not result:
            return json.dumps({"error": f"CREATE returned no rows for {p_name}"})

        row = result[0].as_dict()
        # Normalize keys to lowercase
        row_lower = {k.lower(): v for k, v in row.items()}

        host = row_lower.get("host", "")
        access_roles_raw = row_lower.get("access_roles", "{}")
        if isinstance(access_roles_raw, str):
            import json as json_mod
            access_roles = json_mod.loads(access_roles_raw)
        else:
            access_roles = access_roles_raw or {}

        admin_password = access_roles.get("snowflake_admin", "")

        # Fetch SSL certificate
        ssl_cert = ""
        try:
            desc_result = session.sql(f"DESCRIBE POSTGRES INSTANCE {p_name}").collect()
            for r in desc_result:
                rd = r.as_dict()
                rd_lower = {k.lower(): v for k, v in rd.items()}
                prop = rd_lower.get("property", "").lower()
                if prop in ("certificate", "ssl_certificate"):
                    ssl_cert = rd_lower.get("value", "")
                    break
        except Exception:
            pass

        return json.dumps({
            "host": host,
            "user": "snowflake_admin",
            "password": admin_password,
            "ssl_cert": ssl_cert,
            "error": None,
        })
    except Exception as e:
        return json.dumps({"error": str(e)})
$$;


-- ============================================================================
-- SP 6: SUSPEND_PG_INSTANCE
-- ============================================================================

CREATE OR REPLACE PROCEDURE suspend_pg_instance(p_name STRING)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'suspend_handler'
EXECUTE AS CALLER
AS
$$
import json

def suspend_handler(session, p_name):
    try:
        session.sql(f"ALTER POSTGRES INSTANCE {p_name} SUSPEND").collect()
        return json.dumps({"success": True, "error": None})
    except Exception as e:
        return json.dumps({"success": False, "error": str(e)})
$$;


-- ============================================================================
-- SP 7: RESUME_PG_INSTANCE
-- ============================================================================

CREATE OR REPLACE PROCEDURE resume_pg_instance(p_name STRING)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'resume_handler'
EXECUTE AS CALLER
AS
$$
import json

def resume_handler(session, p_name):
    try:
        session.sql(f"ALTER POSTGRES INSTANCE {p_name} RESUME").collect()
        return json.dumps({"success": True, "error": None})
    except Exception as e:
        return json.dumps({"success": False, "error": str(e)})
$$;


-- ============================================================================
-- SP 8: DROP_PG_INSTANCE
-- ============================================================================

CREATE OR REPLACE PROCEDURE drop_pg_instance(p_name STRING)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'drop_handler'
EXECUTE AS CALLER
AS
$$
import json

def drop_handler(session, p_name):
    try:
        session.sql(f"DROP POSTGRES INSTANCE {p_name}").collect()
        return json.dumps({"success": True, "error": None})
    except Exception as e:
        return json.dumps({"success": False, "error": str(e)})
$$;


-- ============================================================================
-- SP 9: ROTATE_PG_CREDENTIALS
-- ============================================================================
-- Resets access credentials and returns new connection details.
-- Includes propagation delay wait.
-- ============================================================================

CREATE OR REPLACE PROCEDURE rotate_pg_credentials(
    p_name STRING,
    p_propagation_delay FLOAT
)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'rotate_handler'
EXECUTE AS CALLER
AS
$$
import json
import time


def rotate_handler(session, p_name, p_propagation_delay):
    """Reset credentials and return new connection details."""
    try:
        # 1. Get host from DESCRIBE
        desc_result = session.sql(f"DESCRIBE POSTGRES INSTANCE {p_name}").collect()
        props = {}
        for r in desc_result:
            rd = r.as_dict()
            rd_lower = {k.lower(): v for k, v in rd.items()}
            prop = rd_lower.get("property", "").lower()
            val = rd_lower.get("value", "")
            props[prop] = val

        host = props.get("host", "")
        if not host:
            return json.dumps({"error": f"No host found for {p_name}"})

        # 2. Reset access
        sql = f"ALTER POSTGRES INSTANCE {p_name} RESET ACCESS FOR 'snowflake_admin'"
        result = session.sql(sql).collect()
        if not result:
            return json.dumps({"error": f"RESET ACCESS returned no rows for {p_name}"})

        row = result[0].as_dict()
        row_lower = {k.lower(): v for k, v in row.items()}
        admin_password = row_lower.get("password", "")

        if not admin_password:
            return json.dumps({"error": f"No password in RESET ACCESS response for {p_name}"})

        # 3. Wait for credential propagation
        if p_propagation_delay > 0:
            time.sleep(p_propagation_delay)

        # 4. Get SSL cert
        ssl_cert = props.get("certificate", "") or props.get("ssl_certificate", "")

        return json.dumps({
            "host": host,
            "user": "snowflake_admin",
            "password": admin_password,
            "ssl_cert": ssl_cert,
            "error": None,
        })
    except Exception as e:
        return json.dumps({"error": str(e)})
$$;


-- ============================================================================
-- SP 10: GET_PG_INSTANCE_STATE
-- ============================================================================
-- Returns the current state of a Postgres instance (READY, PROVISIONING, etc.)
-- ============================================================================

CREATE OR REPLACE PROCEDURE get_pg_instance_state(p_name STRING)
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'state_handler'
EXECUTE AS CALLER
AS
$$
import json

def state_handler(session, p_name):
    try:
        result = session.sql(f"SHOW POSTGRES INSTANCES LIKE '{p_name}'").collect()
        if not result:
            return json.dumps({"state": "UNKNOWN", "error": None})
        row = result[0].as_dict()
        row_lower = {k.lower(): v for k, v in row.items()}
        state = row_lower.get("state", "UNKNOWN").upper()
        return json.dumps({"state": state, "error": None})
    except Exception as e:
        return json.dumps({"state": "UNKNOWN", "error": str(e)})
$$;


-- ============================================================================
-- SP 11: SHOW_PG_INSTANCES
-- ============================================================================
-- Lists all Postgres instances in the account.
-- ============================================================================

CREATE OR REPLACE PROCEDURE show_pg_instances()
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'show_handler'
EXECUTE AS CALLER
AS
$$
import json

def show_handler(session):
    try:
        result = session.sql("SHOW POSTGRES INSTANCES").collect()
        instances = []
        for r in result:
            rd = r.as_dict()
            rd_lower = {k.lower(): v for k, v in rd.items()}
            instances.append(rd_lower)
        return json.dumps({"instances": instances, "error": None})
    except Exception as e:
        return json.dumps({"instances": [], "error": str(e)})
$$;
