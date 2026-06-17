"""
Snowflake SQL operations for managing Postgres instances.

All mutating operations (CREATE, ALTER, DROP) use a threading.Lock
to ensure only one call runs at a time on the shared connection.
"""

import json
import tomllib
from pathlib import Path
from threading import Lock
from typing import Optional

import snowflake.connector
import snowflake.connector.errors

CERT_DIR = Path.home() / ".snowflake" / "postgres" / "certs"


def connect_snowflake_sis() -> "snowflake.connector.SnowflakeConnection":
    """
    Return the active Snowflake session when running inside Streamlit in Snowflake.

    SiS injects the session automatically — no browser auth or connections.toml
    needed.  The returned object is a SnowflakeSQLConnection (Snowpark) wrapped
    to look like a snowflake.connector connection for compatibility with the rest
    of snowflake_ops.py.
    """
    try:
        from snowflake.snowpark.context import get_active_session
        session = get_active_session()
        # snowpark sessions expose a .connection attribute that is a real
        # snowflake.connector.SnowflakeConnection
        return session.connection
    except ImportError as exc:
        raise RuntimeError(
            "snowflake.snowpark not available — are you running inside SiS?"
        ) from exc


def connect_snowflake(connection_name: str = "DEMO178") -> snowflake.connector.SnowflakeConnection:
    """
    Connect to Snowflake using a named connection from ~/.snowflake/connections.toml.

    Uses externalbrowser auth if no authenticator is specified in the config
    (standard for SSO accounts). This MUST be called from the Streamlit main
    thread so the browser window can open.
    """
    config_path = Path.home() / ".snowflake" / "connections.toml"
    with open(config_path, "rb") as f:
        config = tomllib.load(f)

    connections = config.get("connections", {})
    if connection_name not in connections:
        raise ValueError(
            f"Connection '{connection_name}' not found in {config_path}. "
            f"Available: {list(connections.keys())}"
        )

    conn_cfg = connections[connection_name]

    connect_kwargs = {
        "account": conn_cfg["account"],
        "user": conn_cfg["user"],
        "role": conn_cfg.get("role"),
        "warehouse": conn_cfg.get("warehouse"),
        "database": conn_cfg.get("database"),
        "schema": conn_cfg.get("schema"),
    }

    # Determine auth method
    if "authenticator" in conn_cfg:
        connect_kwargs["authenticator"] = conn_cfg["authenticator"]
    elif "password" in conn_cfg:
        connect_kwargs["password"] = conn_cfg["password"]
    elif "private_key_path" in conn_cfg:
        connect_kwargs["private_key_path"] = conn_cfg["private_key_path"]
        if "private_key_passphrase" in conn_cfg:
            connect_kwargs["private_key_passphrase"] = conn_cfg["private_key_passphrase"]
    else:
        # Default to externalbrowser for SSO accounts
        connect_kwargs["authenticator"] = "externalbrowser"

    # Remove None values
    connect_kwargs = {k: v for k, v in connect_kwargs.items() if v is not None}

    return snowflake.connector.connect(**connect_kwargs)


def show_instances(conn: snowflake.connector.SnowflakeConnection, lock: Lock) -> list[dict]:
    """List all Postgres instances in the account."""
    with lock:
        cursor = conn.cursor(snowflake.connector.DictCursor)
        try:
            cursor.execute("SHOW POSTGRES INSTANCES")
            return cursor.fetchall()
        except snowflake.connector.errors.ProgrammingError:
            return []
        finally:
            cursor.close()


def get_instance_state(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> str:
    """
    Return the current state of a Postgres instance, e.g. 'READY', 'PROVISIONING'.
    Returns 'UNKNOWN' if the instance is not found.
    """
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(f"SHOW POSTGRES INSTANCES LIKE '{name}'")
            rows = cursor.fetchall()
            if not rows:
                return "UNKNOWN"
            columns = [desc[0].lower() for desc in cursor.description]
            row_dict = dict(zip(columns, rows[0]))
            return row_dict.get("state", "UNKNOWN").upper()
        finally:
            cursor.close()


def create_instance(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
    compute_family: str,
    storage_gb: int = 10,
    network_policy: str = "",
) -> dict:
    """
    Create a new Postgres instance and return connection credentials.

    Returns:
        {
            "host": str,
            "user": str,        # snowflake_admin
            "password": str,    # never logged
            "ssl_cert_path": str,
        }
    """
    network_policy_clause = (
        f"\n            NETWORK_POLICY = '{network_policy}'" if network_policy else ""
    )
    sql = f"""
        CREATE POSTGRES INSTANCE {name}
            COMPUTE_FAMILY = '{compute_family}'
            STORAGE_SIZE_GB = {storage_gb}
            AUTHENTICATION_AUTHORITY = POSTGRES{network_policy_clause}
    """
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(sql)
            row = cursor.fetchone()
            if row is None:
                raise RuntimeError(f"CREATE POSTGRES INSTANCE returned no rows for {name}")

            columns = [desc[0].lower() for desc in cursor.description]
            row_dict = dict(zip(columns, row))
        finally:
            cursor.close()

    host = row_dict.get("host", "")

    # Parse access_roles — format: {"snowflake_admin": "password", "application": "..."}
    access_roles_raw = row_dict.get("access_roles", "{}")
    if isinstance(access_roles_raw, str):
        try:
            access_roles = json.loads(access_roles_raw)
        except json.JSONDecodeError:
            access_roles = {}
    else:
        access_roles = access_roles_raw or {}

    admin_password = access_roles.get("snowflake_admin", "")
    if not admin_password:
        raise RuntimeError(
            f"Could not extract snowflake_admin password from CREATE response for {name}"
        )

    # Fetch CA certificate for verify-ca SSL mode
    ssl_cert_path = _fetch_cert(conn, lock, name, host)

    return {
        "host": host,
        "user": "snowflake_admin",
        "password": admin_password,
        "ssl_cert_path": ssl_cert_path,
    }


def _fetch_cert(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
    host: str,
) -> str:
    """
    Fetch the CA certificate for a Postgres instance and save to disk.
    Returns the path to the cert file, or empty string on failure.
    """
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(f"DESCRIBE POSTGRES INSTANCE {name}")
            rows = cursor.fetchall()
            columns = [desc[0].lower() for desc in cursor.description]
            props = {
                row[columns.index("property")].lower(): row[columns.index("value")]
                for row in rows
                if len(row) >= len(columns)
            }
        except Exception:
            return ""
        finally:
            cursor.close()

    cert_pem = props.get("certificate", "") or props.get("ssl_certificate", "")
    if not cert_pem:
        return ""

    try:
        CERT_DIR.mkdir(parents=True, exist_ok=True)
        cert_file = CERT_DIR / f"{name}.pem"
        cert_file.write_text(cert_pem)
        return str(cert_file)
    except OSError:
        return ""


def suspend_instance(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> None:
    """Suspend a Postgres instance to stop billing."""
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(f"ALTER POSTGRES INSTANCE {name} SUSPEND")
        finally:
            cursor.close()


def resume_instance(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> None:
    """Resume a suspended Postgres instance."""
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(f"ALTER POSTGRES INSTANCE {name} RESUME")
        finally:
            cursor.close()


def rotate_credentials(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
    propagation_delay: float = 15.0,
) -> dict:
    """
    Regenerate credentials for an existing Postgres instance and return
    connection details in the same format as create_instance().

    Uses:
      - DESCRIBE to get the host
      - RESET ACCESS FOR 'snowflake_admin' to get a fresh password

    Note: After RESET ACCESS, the new password takes ~15-20 seconds to
    propagate to the running Postgres server. The propagation_delay parameter
    controls how long to wait before returning.

    Returns:
        {"host": str, "user": str, "password": str, "ssl_cert_path": str}
    """
    import time

    # 1. Get host from DESCRIBE
    props = describe_instance(conn, lock, name)
    if props is None:
        raise RuntimeError(f"Instance {name} not found via DESCRIBE")
    host = props.get("host", "")
    if not host:
        raise RuntimeError(f"No host found in DESCRIBE for {name}")

    # 2. Reset access to get a new password
    sql = f"ALTER POSTGRES INSTANCE {name} RESET ACCESS FOR 'snowflake_admin'"
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(sql)
            row = cursor.fetchone()
            if row is None:
                raise RuntimeError(
                    f"RESET ACCESS returned no rows for {name}"
                )
            columns = [desc[0].lower() for desc in cursor.description]
            row_dict = dict(zip(columns, row))
        finally:
            cursor.close()

    admin_password = row_dict.get("password", "")
    if not admin_password:
        raise RuntimeError(
            f"Could not extract password from RESET ACCESS response for {name}"
        )

    # 3. Wait for credential propagation (~15-20s on Snowflake Postgres)
    if propagation_delay > 0:
        time.sleep(propagation_delay)

    # 4. Fetch/refresh the SSL cert
    ssl_cert_path = _fetch_cert(conn, lock, name, host)

    return {
        "host": host,
        "user": "snowflake_admin",
        "password": admin_password,
        "ssl_cert_path": ssl_cert_path,
    }


def drop_instance(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> None:
    """Permanently drop a Postgres instance."""
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(f"DROP POSTGRES INSTANCE {name}")
        finally:
            cursor.close()


def drop_instances_by_prefix(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    prefix: str = "pgpool_",
) -> list[str]:
    """
    Drop all Postgres instances whose names start with `prefix`.

    Returns the list of instance names that were dropped.
    This is used by the Destroy Pool button to clean up all app-created instances.
    """
    rows = show_instances(conn, lock)
    names_to_drop = [
        row.get("name", row.get("NAME", ""))
        for row in rows
        if row.get("name", row.get("NAME", "")).lower().startswith(prefix.lower())
    ]
    for name in names_to_drop:
        try:
            drop_instance(conn, lock, name)
        except Exception:
            pass  # best-effort; caller sees the returned list
    return names_to_drop


def describe_instance(
    conn: snowflake.connector.SnowflakeConnection,
    lock: Lock,
    name: str,
) -> Optional[dict]:
    """
    Return a property dict for a Postgres instance from DESCRIBE.
    Returns None if the instance is not found.
    """
    with lock:
        cursor = conn.cursor()
        try:
            cursor.execute(f"DESCRIBE POSTGRES INSTANCE {name}")
            rows = cursor.fetchall()
            if not rows:
                return None
            columns = [desc[0].lower() for desc in cursor.description]
            return {
                row[columns.index("property")].lower(): row[columns.index("value")]
                for row in rows
                if len(row) >= len(columns)
            }
        except snowflake.connector.errors.ProgrammingError:
            return None
        finally:
            cursor.close()
