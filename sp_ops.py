"""
Stored Procedure operations for the agent pool simulation.

This module replaces direct psycopg2 calls (pg_ops.py) with Snowflake stored
procedure calls. All Postgres traffic flows through warehouse compute, allowing
the network policy to be locked down to static warehouse egress IPs.

Each function calls a permanent stored procedure via the Snowflake connection
and parses the JSON result.
"""

import json
from threading import Lock
from typing import Optional

import snowflake.connector

# Fully-qualified schema where SPs are deployed
_SP_SCHEMA = "AGENTIC_ANALYTICS_VHOL.PUBLIC"


# ---------------------------------------------------------------------------
# Helper: call a stored procedure and parse JSON result
# ---------------------------------------------------------------------------

def _call_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    sql: str,
) -> dict:
    """
    Execute a CALL statement and parse the JSON string result.
    Each call creates its own cursor — no lock needed since the Snowflake
    connector supports concurrent cursor execution on a single connection.
    The lock parameter is kept for API compatibility but not used.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        row = cursor.fetchone()
        if row is None:
            return {"error": "SP returned no result"}
        return json.loads(row[0])
    finally:
        cursor.close()


def _call_sp_unlocked(
    conn: snowflake.connector.SnowflakeConnection,
    sql: str,
) -> dict:
    """
    Execute a CALL statement without locking (for use in dedicated threads
    where the caller manages concurrency via separate cursors or connections).
    """
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        row = cursor.fetchone()
        if row is None:
            return {"error": "SP returned no result"}
        return json.loads(row[0])
    finally:
        cursor.close()


def _submit_sp_async(
    conn: snowflake.connector.SnowflakeConnection,
    sql: str,
) -> str:
    """
    Submit a CALL statement asynchronously. Returns the query_id immediately
    without waiting for the SP to finish. Use get_async_sp_result() to poll.
    """
    cursor = conn.cursor()
    cursor.execute_async(sql)
    query_id = cursor.sfqid
    cursor.close()
    return query_id


def get_async_sp_result(
    conn: snowflake.connector.SnowflakeConnection,
    query_id: str,
) -> dict | None:
    """
    Check if an async SP call has completed.
    Returns the parsed JSON result dict if done, or None if still running.
    Raises on error.
    """
    from snowflake.connector.constants import QueryStatus
    status = conn.get_query_status_throw_if_error(query_id)
    if status == QueryStatus.SUCCESS:
        cursor = conn.cursor()
        cursor.get_results_from_sfqid(query_id)
        row = cursor.fetchone()
        cursor.close()
        if row:
            return json.loads(row[0])
        return {"error": "No result from async SP"}
    return None  # still running


# ---------------------------------------------------------------------------
# Session operations (replace pg_ops direct calls)
# ---------------------------------------------------------------------------

def run_agent_session_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    host: str,
    user: str,
    password: str,
    ssl_cert: str,
    db_name: str,
    target_duration: float,
    avg_reads: int = 5,
    avg_writes: int = 3,
) -> dict:
    """
    Call the run_agent_session stored procedure.
    This runs the entire session lifecycle (create DB, queries, close) on
    warehouse compute.

    Uses _call_sp_unlocked because this is a long-running call (~30s) and
    must not hold the shared lock — multiple sessions run concurrently.

    Returns dict with:
        connect_ms, queries_run, total_ops, latency_samples, error
    """
    # Escape single quotes in credentials
    host_esc = host.replace("'", "''")
    user_esc = user.replace("'", "''")
    pass_esc = password.replace("'", "''")
    cert_esc = ssl_cert.replace("'", "''")
    db_esc = db_name.replace("'", "''")

    sql = (
        f"CALL {_SP_SCHEMA}.run_agent_session("
        f"'{host_esc}', '{user_esc}', '{pass_esc}', '{cert_esc}', "
        f"'{db_esc}', {target_duration}, {avg_reads}, {avg_writes})"
    )
    return _call_sp_unlocked(conn, sql)


def run_agent_session_async(
    conn: snowflake.connector.SnowflakeConnection,
    host: str,
    user: str,
    password: str,
    ssl_cert: str,
    db_name: str,
    target_duration: float,
    avg_reads: int = 5,
    avg_writes: int = 3,
) -> str:
    """
    Submit run_agent_session SP asynchronously. Returns query_id immediately.
    Use get_async_sp_result(conn, query_id) to poll for completion.
    """
    host_esc = host.replace("'", "''")
    user_esc = user.replace("'", "''")
    pass_esc = password.replace("'", "''")
    cert_esc = ssl_cert.replace("'", "''")
    db_esc = db_name.replace("'", "''")

    sql = (
        f"CALL {_SP_SCHEMA}.run_agent_session("
        f"'{host_esc}', '{user_esc}', '{pass_esc}', '{cert_esc}', "
        f"'{db_esc}', {target_duration}, {avg_reads}, {avg_writes})"
    )
    return _submit_sp_async(conn, sql)


def drop_session_db_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    host: str,
    user: str,
    password: str,
    ssl_cert: str,
    db_name: str,
) -> dict:
    """
    Call the drop_session_db stored procedure.
    Returns dict with: success, error
    """
    host_esc = host.replace("'", "''")
    user_esc = user.replace("'", "''")
    pass_esc = password.replace("'", "''")
    cert_esc = ssl_cert.replace("'", "''")
    db_esc = db_name.replace("'", "''")

    sql = (
        f"CALL {_SP_SCHEMA}.drop_session_db("
        f"'{host_esc}', '{user_esc}', '{pass_esc}', '{cert_esc}', '{db_esc}')"
    )
    return _call_sp(conn, lock, sql)


def get_instance_stats_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    host: str,
    user: str,
    password: str,
    ssl_cert: str,
) -> dict:
    """
    Call the get_pg_instance_stats stored procedure.
    Returns dict with: active_backends, idle_backends, total_backends, idle_in_txn
    """
    host_esc = host.replace("'", "''")
    user_esc = user.replace("'", "''")
    pass_esc = password.replace("'", "''")
    cert_esc = ssl_cert.replace("'", "''")

    sql = (
        f"CALL {_SP_SCHEMA}.get_pg_instance_stats("
        f"'{host_esc}', '{user_esc}', '{pass_esc}', '{cert_esc}')"
    )
    return _call_sp(conn, lock, sql)


def drop_orphaned_session_dbs_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    host: str,
    user: str,
    password: str,
    ssl_cert: str,
) -> dict:
    """
    Call the drop_orphaned_session_dbs stored procedure.
    Returns dict with: dropped (int), errors (list)
    """
    host_esc = host.replace("'", "''")
    user_esc = user.replace("'", "''")
    pass_esc = password.replace("'", "''")
    cert_esc = ssl_cert.replace("'", "''")

    sql = (
        f"CALL {_SP_SCHEMA}.drop_orphaned_session_dbs("
        f"'{host_esc}', '{user_esc}', '{pass_esc}', '{cert_esc}')"
    )
    return _call_sp(conn, lock, sql)


# ---------------------------------------------------------------------------
# Instance lifecycle (replace snowflake_ops direct calls)
# ---------------------------------------------------------------------------

def create_instance_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
    compute_family: str,
    storage_gb: int = 10,
    network_policy: str = "",
) -> dict:
    """
    Call the create_pg_instance stored procedure.
    Returns dict with: host, user, password, ssl_cert, error
    """
    sql = (
        f"CALL {_SP_SCHEMA}.create_pg_instance("
        f"'{name}', '{compute_family}', {storage_gb}, '{network_policy}')"
    )
    return _call_sp(conn, lock, sql)


def suspend_instance_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> dict:
    """Call the suspend_pg_instance stored procedure."""
    sql = f"CALL {_SP_SCHEMA}.suspend_pg_instance('{name}')"
    return _call_sp(conn, lock, sql)


def resume_instance_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> dict:
    """Call the resume_pg_instance stored procedure."""
    sql = f"CALL {_SP_SCHEMA}.resume_pg_instance('{name}')"
    return _call_sp(conn, lock, sql)


def drop_instance_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> dict:
    """Call the drop_pg_instance stored procedure."""
    sql = f"CALL {_SP_SCHEMA}.drop_pg_instance('{name}')"
    return _call_sp(conn, lock, sql)


def rotate_credentials_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
    propagation_delay: float = 15.0,
) -> dict:
    """
    Call the rotate_pg_credentials stored procedure.
    Returns dict with: host, user, password, ssl_cert, error
    """
    sql = f"CALL {_SP_SCHEMA}.rotate_pg_credentials('{name}', {propagation_delay})"
    return _call_sp(conn, lock, sql)


def get_instance_state_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> str:
    """
    Call the get_pg_instance_state stored procedure.
    Returns the state string (e.g. 'READY', 'PROVISIONING').
    """
    sql = f"CALL {_SP_SCHEMA}.get_pg_instance_state('{name}')"
    result = _call_sp(conn, lock, sql)
    return result.get("state", "UNKNOWN")


def show_instances_sp(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
) -> list[dict]:
    """
    Call the show_pg_instances stored procedure.
    Returns list of instance dicts.
    """
    sql = f"CALL {_SP_SCHEMA}.show_pg_instances()"
    result = _call_sp(conn, lock, sql)
    return result.get("instances", [])
