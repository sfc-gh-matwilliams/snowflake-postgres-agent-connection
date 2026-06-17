"""
resume_test.py — Measures and compares:
  1. Time to RESUME a suspended pgpool_* instance
  2. Time to CREATE a brand-new pgpool_* instance

Run this script once to generate concrete numbers for the demo talking point:
  "Resume takes ~60s vs 4+ minutes to provision new"

Usage:
    python resume_test.py [--connection DEMO178]

Prerequisites:
  - At least one pgpool_* instance must exist in Snowflake.
  - If all instances are READY, the script suspends one temporarily for the test
    and restores it to READY after measuring.
  - Requires ~/.snowflake/connections.toml with a valid named connection.
"""

import argparse
import threading
import time

from snowflake_ops import (
    connect_snowflake,
    show_instances,
    suspend_instance,
    resume_instance,
    rotate_credentials,
    create_instance,
    drop_instance,
    get_instance_state,
)
from pool_manager import POOL_STORAGE_GB, POOL_NETWORK_POLICY

_SF_LOCK = threading.Lock()


def wait_for_ready(conn, name: str, timeout: int = 600) -> float:
    """Poll until READY, return elapsed seconds. Raises TimeoutError."""
    t0 = time.time()
    while True:
        elapsed = time.time() - t0
        if elapsed > timeout:
            raise TimeoutError(f"{name} did not reach READY within {timeout}s")
        state = get_instance_state(conn, _SF_LOCK, name)
        if state == "READY":
            return elapsed
        print(f"  {name}: {state} — {elapsed:.0f}s elapsed…", end="\r")
        time.sleep(5)


def test_resume(conn, instance_name: str) -> float:
    """Suspend then resume the instance. Returns resume time in seconds."""
    print(f"\n[RESUME TEST] Suspending {instance_name}…")
    suspend_instance(conn, _SF_LOCK, instance_name)

    # Wait for suspend to complete (async operation)
    print("  Waiting for SUSPENDED state…", end="")
    while True:
        state = get_instance_state(conn, _SF_LOCK, instance_name)
        if state == "SUSPENDED":
            break
        print(".", end="", flush=True)
        time.sleep(5)
    print(" done.")

    print(f"[RESUME TEST] Resuming {instance_name}…")
    t_start = time.time()
    resume_instance(conn, _SF_LOCK, instance_name)
    elapsed = wait_for_ready(conn, instance_name)

    # Rotate credentials so the instance is usable after the test
    rotate_credentials(conn, _SF_LOCK, instance_name)

    return elapsed


def test_create(conn, test_name: str = "pgpool_resumetest") -> float:
    """Create and immediately drop a new instance. Returns provision time in seconds."""
    # Clean up any leftover test instance
    try:
        drop_instance(conn, _SF_LOCK, test_name)
        time.sleep(2)
    except Exception:
        pass

    print(f"\n[CREATE TEST] Creating {test_name} ({POOL_NETWORK_POLICY})…")
    t_start = time.time()
    create_instance(
        conn, _SF_LOCK,
        test_name,
        "BURST_S",
        POOL_STORAGE_GB,
        POOL_NETWORK_POLICY,
    )
    elapsed = wait_for_ready(conn, test_name)

    print(f"\n[CREATE TEST] Dropping {test_name}…")
    drop_instance(conn, _SF_LOCK, test_name)

    return elapsed


def main():
    parser = argparse.ArgumentParser(description="Resume vs Create timing test")
    parser.add_argument("--connection", default="DEMO178",
                        help="Snowflake connection name from connections.toml")
    parser.add_argument("--skip-create", action="store_true",
                        help="Skip the create test (saves 4+ minutes)")
    args = parser.parse_args()

    print(f"Connecting to Snowflake ({args.connection})…")
    conn = connect_snowflake(args.connection)
    print("Connected.\n")

    # Find a READY pgpool_* instance to use for the resume test
    rows = show_instances(conn, _SF_LOCK)
    pgpool = [
        r for r in rows
        if r.get("name", r.get("NAME", "")).lower().startswith("pgpool_")
        and r.get("state", r.get("STATE", "")).upper() == "READY"
    ]

    if not pgpool:
        print("No READY pgpool_* instances found. Start the app first to provision some.")
        return

    resume_target = pgpool[0].get("name", pgpool[0].get("NAME"))

    # ── Resume test ──────────────────────────────────────────────────────────
    resume_secs = test_resume(conn, resume_target)
    print(f"\n  ✓ RESUME:  {resume_target} → READY in {resume_secs:.0f} seconds  "
          f"({resume_secs/60:.1f} minutes)")

    # ── Create test (optional) ───────────────────────────────────────────────
    create_secs = None
    if not args.skip_create:
        create_secs = test_create(conn)
        print(f"  ✓ CREATE:  pgpool_resumetest → READY in {create_secs:.0f} seconds  "
              f"({create_secs/60:.1f} minutes)")

    # ── Summary ──────────────────────────────────────────────────────────────
    print("\n" + "=" * 56)
    print("  RESULT SUMMARY")
    print("=" * 56)
    print(f"  Resume existing instance : {resume_secs:>5.0f}s  ({resume_secs/60:.1f} min)")
    if create_secs is not None:
        print(f"  Provision new instance   : {create_secs:>5.0f}s  ({create_secs/60:.1f} min)")
        speedup = create_secs / resume_secs if resume_secs > 0 else float("inf")
        print(f"  Resume is {speedup:.1f}x faster")
    print("=" * 56)

    conn.close()


if __name__ == "__main__":
    main()
