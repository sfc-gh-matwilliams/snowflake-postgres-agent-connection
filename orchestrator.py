"""
Background orchestration thread for the Postgres Agent Pool.

Responsibilities:
  1. Advance session lifecycles (end sessions that exceed their target duration)
  2. Poll PROVISIONING instances until Snowflake confirms them READY
  3. Generate new simulated agent sessions (Poisson arrival process)
  4. Scale up: provision a new instance when utilization > provision_threshold
  5. Scale down: suspend an idle instance when utilization < decommission_threshold
                 and ready instances > base_instances
  6. Record rolling metrics for time-series charts

All Postgres interactions are routed through stored procedures running on
warehouse compute. This enables network policy lockdown to static warehouse IPs.
"""

import json
import random
import threading
import time
import uuid

import snowflake.connector

from pool_manager import (
    InstanceRecord, InstanceState, PoolConfig, PoolManager,
    SessionRecord, SessionState,
    POOL_STORAGE_GB, POOL_NETWORK_POLICY,
)
from sp_ops import (
    run_agent_session_sp,
    run_agent_session_async,
    get_async_sp_result,
    drop_session_db_sp,
    get_instance_stats_sp,
    drop_orphaned_session_dbs_sp,
    create_instance_sp,
    get_instance_state_sp,
    suspend_instance_sp,
    resume_instance_sp,
    rotate_credentials_sp,
    show_instances_sp,
)


class Orchestrator(threading.Thread):
    """
    Daemon thread that drives pool orchestration and session simulation.

    Usage:
        orch = Orchestrator(pool, sf_conn, sf_lock)
        orch.start()
        ...
        orch.stop()
    """

    TICK_INTERVAL = 2.0  # seconds between orchestrator ticks

    def __init__(
        self,
        pool: PoolManager,
        sf_conn: snowflake.connector.SnowflakeConnection,
        sf_lock: threading.Lock,
    ):
        super().__init__(daemon=True, name="PoolOrchestrator")
        self.pool = pool
        self._sf_conn = sf_conn
        self._sf_lock = sf_lock
        self._stop_event = threading.Event()
        self._next_session_at = time.monotonic()  # when to spawn the next session

    # ----------------------------------------------------------------- control

    def stop(self) -> None:
        """Signal the orchestrator to stop after the current tick."""
        self._stop_event.set()

    def is_running(self) -> bool:
        return self.is_alive() and not self._stop_event.is_set()

    # -------------------------------------------------------------------- main

    def run(self) -> None:
        self.pool.log_event("ORCHESTRATOR", "Orchestrator started")
        self._import_existing_instances()
        while not self._stop_event.is_set():
            try:
                self._tick()
            except Exception as exc:
                self.pool.log_event("ERROR", f"Orchestrator tick error: {exc}")
            self._stop_event.wait(timeout=self.TICK_INTERVAL)
        self.pool.log_event("ORCHESTRATOR", "Orchestrator stopped")

    # -------------------------------------------------------------------- tick

    def _tick(self) -> None:
        config = self.pool.get_config()

        self._check_provisioning_instances()
        self._maybe_generate_session(config)
        self._maybe_scale_up(config)
        self._maybe_scale_down(config)
        self._poll_instance_stats()
        self.pool.record_metrics()

    # --------------------------------------------------------- session lifecycle

    def _advance_sessions(self) -> None:
        """
        Find sessions whose target duration has elapsed and mark them COMPLETING.
        A separate cleanup thread does the actual DROP DATABASE.
        """
        now = time.time()
        # Build a list of (instance_name, session_id, creds) to avoid holding the
        # lock while doing potentially slow Postgres work
        to_end = []
        with self.pool._lock:
            for inst in self.pool._instances.values():
                for sess in list(inst.sessions.values()):
                    if (
                        sess.state == SessionState.ACTIVE
                        and now - sess.started_at >= sess.target_duration
                    ):
                        sess.state = SessionState.COMPLETING
                        to_end.append((inst.name, sess.session_id,
                                       inst.host, inst.user,
                                       inst.password, inst.ssl_cert_path,
                                       sess.db_name, sess.queries_run,
                                       sess.target_duration))

        for item in to_end:
            (inst_name, sess_id, host, user, password,
             ssl_cert_path, db_name, queries_run, duration) = item
            t = threading.Thread(
                target=self._cleanup_session,
                args=(inst_name, sess_id, host, user, password,
                      ssl_cert_path, db_name, queries_run, duration),
                daemon=True,
            )
            t.start()

    def _cleanup_session(
        self,
        inst_name: str,
        sess_id: str,
        host: str,
        user: str,
        password: str,
        ssl_cert: str,
        db_name: str,
        queries_run: int,
        duration: float,
    ) -> None:
        try:
            drop_session_db_sp(
                self._sf_conn, self._sf_lock,
                host, user, password, ssl_cert, db_name,
            )
        except Exception as exc:
            self.pool.log_event("ERROR", f"Failed to drop {db_name}: {exc}", inst_name)
        finally:
            self.pool.remove_session(inst_name, sess_id)
            self.pool.log_event(
                "SESSION_END",
                f"Session {sess_id[:8]} ended — {queries_run} queries, "
                f"duration {duration:.1f}s",
                inst_name,
            )

    # ----------------------------------------- poll provisioning instances

    def _check_provisioning_instances(self) -> None:
        """
        Query Snowflake for the state of each PROVISIONING instance.
        When one becomes READY, update its record and log the event.
        """
        names = self.pool.get_provisioning_names()
        for name in names:
            try:
                state = get_instance_state_sp(self._sf_conn, self._sf_lock, name)
                if state == "READY":
                    # Instance is ready — creds were set when CREATE returned;
                    # now just flip the state flag.
                    self.pool.set_instance_state(name, InstanceState.READY)
                    with self.pool._lock:
                        inst = self.pool._instances.get(name)
                        if inst:
                            inst.ready_at = time.time()
                    elapsed = ""
                    with self.pool._lock:
                        inst = self.pool._instances.get(name)
                        if inst and inst.ready_at and inst.provisioned_at:
                            secs = inst.ready_at - inst.provisioned_at
                            elapsed = f" (provisioned in {secs/60:.1f} min)"
                    self.pool.log_event(
                        "INSTANCE_READY",
                        f"Instance {name} is now READY{elapsed}",
                        name,
                    )
            except Exception as exc:
                self.pool.log_event("ERROR", f"State poll failed for {name}: {exc}", name)

    # ---------------------------------------------------------- session generation

    def _maybe_generate_session(self, config: PoolConfig) -> None:
        """
        Spawn new sessions based on the Poisson arrival clock.
        May generate MULTIPLE sessions per tick if the rate demands it.
        """
        now = time.monotonic()
        rate_per_sec = config.sessions_per_minute / 60.0

        # Clamp a stale future arrival so rate increases feel immediate
        if rate_per_sec > 0:
            mean_interval = 1.0 / rate_per_sec
            if self._next_session_at > now + mean_interval:
                self._next_session_at = now + mean_interval

        if rate_per_sec <= 0:
            self._next_session_at = now + 3600
            return

        # Generate ALL sessions whose arrival time has passed
        sessions_spawned = 0
        max_per_tick = 10  # cap to avoid runaway spawns
        while now >= self._next_session_at and sessions_spawned < max_per_tick:
            self._start_session(config)
            sessions_spawned += 1
            # Schedule next arrival
            self._next_session_at += random.expovariate(rate_per_sec)

    def _start_session(self, config: PoolConfig) -> None:
        inst = self.pool.get_ready_instance_with_capacity()
        if inst is None:
            self.pool.log_event(
                "SESSION_QUEUED",
                "No available capacity — session dropped (all slots occupied)",
            )
            return

        session_id = uuid.uuid4().hex[:12]
        db_name = f"session_{session_id}"
        # Normal distribution around avg_session_length, floored at 2s
        duration = max(2.0, random.gauss(
            config.avg_session_length_secs,
            config.avg_session_length_secs * 0.3,
        ))

        session = SessionRecord(
            session_id=session_id,
            db_name=db_name,
            instance_name=inst.name,
            state=SessionState.CONNECTING,
            started_at=time.time(),
            target_duration=duration,
        )
        self.pool.add_session(session)

        # Snapshot credentials before spawning the thread
        creds = self.pool.get_instance_creds(inst.name)
        if creds is None:
            self.pool.remove_session(inst.name, session_id)
            return

        t = threading.Thread(
            target=self._run_session,
            args=(inst.name, session_id, creds, session),
            daemon=True,
        )
        t.start()

    def _run_session(
        self,
        inst_name: str,
        session_id: str,
        creds: dict,
        session: SessionRecord,
    ) -> None:
        """
        Lifecycle for a single agent session — uses async SP submission.
        Submits the SP call immediately (non-blocking), then polls for
        completion every 3s. This allows true concurrency across sessions.
        """
        # Log start immediately
        with self.pool._lock:
            session.state = SessionState.ACTIVE
        self.pool.log_event(
            "SESSION_START",
            f"Session {session_id[:8]} starting on {inst_name} "
            f"(target: {session.target_duration:.0f}s)",
            inst_name,
        )

        try:
            # Submit SP asynchronously — returns immediately with query_id
            query_id = run_agent_session_async(
                self._sf_conn,
                creds["host"], creds["user"], creds["password"],
                creds.get("ssl_cert_path", ""),
                session.db_name,
                session.target_duration,
                avg_reads=5,
                avg_writes=3,
            )

            # Poll for completion every 3s
            while True:
                time.sleep(3)
                try:
                    result = get_async_sp_result(self._sf_conn, query_id)
                except Exception as exc:
                    # Query failed
                    raise RuntimeError(f"SP execution error: {exc}")

                if result is not None:
                    break  # SP finished

            if result.get("error"):
                raise RuntimeError(result["error"])

            connect_ms = result.get("connect_ms", 0)
            queries_run = result.get("queries_run", 0)

            with self.pool._lock:
                session.connect_time_ms = connect_ms
                session.queries_run = queries_run
                self.pool.metrics.session_create_times.append(connect_ms)

            self.pool.log_event(
                "SESSION_END",
                f"Session {session_id[:8]} completed on {inst_name} "
                f"(DB create: {connect_ms:.0f} ms, {queries_run} queries)",
                inst_name,
            )

            # Record latency samples from SP result
            for sample in result.get("latency_samples", []):
                wall_ms = sample.get("wall_ms", 0)
                server_ms = sample.get("server_ms", 0)
                self.pool.record_query_latency(inst_name, wall_ms, server_ms)

            # Drop the session database
            try:
                drop_session_db_sp(
                    self._sf_conn, self._sf_lock,
                    creds["host"], creds["user"], creds["password"],
                    creds.get("ssl_cert_path", ""),
                    session.db_name,
                )
            except Exception:
                pass  # best-effort cleanup

            # Session complete — remove it from pool
            self.pool.remove_session(inst_name, session_id)

        except Exception as exc:
            self.pool.log_event(
                "ERROR",
                f"Session {session_id[:8]} failed: {exc}",
                inst_name,
            )
            self.pool.remove_session(inst_name, session_id)

    # ---------------------------------------------------- instance stats polling

    def _poll_instance_stats(self) -> None:
        """
        Query pg_stat_activity on every READY instance via stored procedure.
        Records active backend count as a CPU pressure proxy.
        """
        with self.pool._lock:
            ready_names = [
                name for name, inst in self.pool._instances.items()
                if inst.state == InstanceState.READY
            ]

        for name in ready_names:
            creds = self.pool.get_instance_creds(name)
            if creds is None:
                continue
            try:
                stats = get_instance_stats_sp(
                    self._sf_conn, self._sf_lock,
                    creds["host"], creds["user"], creds["password"],
                    creds.get("ssl_cert_path", ""),
                )
                self.pool.record_instance_stats(name, stats.get("active_backends", 0))
            except Exception:
                pass

    # --------------------------------------- startup: import existing instances

    def _import_existing_instances(self) -> None:
        """
        At startup, scan Snowflake for existing pgpool_* instances and import
        them into pool state by rotating their credentials.

        Credential rotation happens in parallel (one thread per instance) so
        startup takes ~15s regardless of instance count.
        """
        try:
            rows = show_instances_sp(self._sf_conn, self._sf_lock)
        except Exception as exc:
            self.pool.log_event("WARNING", f"Could not scan for existing instances: {exc}")
            return

        # Phase 1: Register all instances immediately (prevents scale-up races)
        ready_instances = []
        for row in rows:
            name = row.get("name", row.get("NAME", ""))
            state_str = row.get("state", row.get("STATE", "")).upper()
            cf = row.get("compute_family", row.get("COMPUTE_FAMILY", "BURST_S"))

            if not name.lower().startswith("pgpool_"):
                continue
            if name in {r.name for r in self.pool._instances.values()
                        if hasattr(r, "name")}:
                continue

            # Bump counter for all known instances
            try:
                suffix = int(name.split("_")[-1])
                with self.pool._lock:
                    if suffix > self.pool._instance_counter:
                        self.pool._instance_counter = suffix
            except ValueError:
                pass

            if state_str == "READY":
                inst = InstanceRecord(
                    name=name,
                    state=InstanceState.PROVISIONING,
                    compute_family=cf,
                )
                self.pool.add_instance(inst)
                ready_instances.append((name, cf))

            elif state_str == "SUSPENDED":
                inst = InstanceRecord(
                    name=name,
                    state=InstanceState.DECOMMISSIONED,
                    compute_family=cf,
                )
                self.pool.add_instance(inst)
                self.pool.log_event(
                    "ORCHESTRATOR",
                    f"Imported suspended instance {name} — will resume if needed",
                    name,
                )

        # Phase 2: Rotate credentials in parallel (each takes ~15s)
        if not ready_instances:
            return

        def _rotate_one(name: str):
            try:
                creds = rotate_credentials_sp(self._sf_conn, self._sf_lock, name)
                if creds.get("error"):
                    raise RuntimeError(creds["error"])
                self.pool.set_instance_ready(
                    name,
                    creds["host"], creds["user"], creds["password"],
                    creds.get("ssl_cert", ""),
                )
                self.pool.log_event(
                    "INSTANCE_READY",
                    f"Imported existing READY instance {name} (credentials rotated)",
                    name,
                )
            except Exception as exc:
                self.pool.log_event(
                    "WARNING",
                    f"Could not import {name}: {exc} — will provision fresh",
                    name,
                )
                self.pool.remove_instance(name)

        threads = []
        for name, cf in ready_instances:
            t = threading.Thread(target=_rotate_one, args=(name,), daemon=True)
            t.start()
            threads.append(t)

        # Wait for all rotations to complete before starting the tick loop
        for t in threads:
            t.join(timeout=60)

    # ----------------------------------------- resume a suspended instance

    def _resume_instance(self, inst: InstanceRecord, config: PoolConfig) -> None:
        """
        Resume a suspended instance. Faster than provisioning a new one.
        Rotates credentials after READY (password changes on resume).
        """
        t_start = time.time()
        try:
            self.pool.set_instance_state(inst.name, InstanceState.RESUMING)
            self.pool.log_event(
                "INSTANCE_PROVISIONING",
                f"Resuming suspended instance {inst.name} (faster than new provision)",
                inst.name,
            )
            resume_instance_sp(self._sf_conn, self._sf_lock, inst.name)

            # Poll until READY (log progress every 30s)
            poll_count = 0
            while not self._stop_event.is_set():
                state = get_instance_state_sp(self._sf_conn, self._sf_lock, inst.name)
                if state == "READY":
                    break
                poll_count += 1
                if poll_count % 6 == 0:  # every 30s (6 x 5s)
                    elapsed_so_far = time.time() - t_start
                    self.pool.log_event(
                        "ORCHESTRATOR",
                        f"Instance {inst.name} still resuming ({elapsed_so_far:.0f}s elapsed)",
                        inst.name,
                    )
                time.sleep(5)

            creds = rotate_credentials_sp(self._sf_conn, self._sf_lock, inst.name)
            if creds.get("error"):
                raise RuntimeError(creds["error"])
            self.pool.set_instance_ready(
                inst.name,
                creds["host"], creds["user"], creds["password"], creds.get("ssl_cert", ""),
            )
            elapsed = time.time() - t_start
            self.pool.log_event(
                "INSTANCE_READY",
                f"Instance {inst.name} resumed in {elapsed:.0f}s",
                inst.name,
            )
        except Exception as exc:
            self.pool.log_event("ERROR", f"Failed to resume {inst.name}: {exc}", inst.name)
            self.pool.remove_instance(inst.name)

    # ------------------------------------------------------------ scale up/down

    def _maybe_scale_up(self, config: PoolConfig) -> None:
        """
        Provision new instances when:
          - ready + provisioning < base_instances (parallel baseline fill), OR
          - utilization >= provision_threshold and nothing already provisioning
            (reactive scale-up, one at a time to avoid overshoot)

        Baseline fill is always parallel: all missing instances are kicked off
        in the same tick so PGPOOL_001 and PGPOOL_002 (etc.) provision concurrently.
        """
        utilization = self.pool.get_utilization()
        n_provisioning = self.pool.count_by_state(InstanceState.PROVISIONING)
        n_resuming     = self.pool.count_by_state(InstanceState.RESUMING)
        n_ready        = self.pool.count_by_state(InstanceState.READY)
        n_in_flight    = n_ready + n_provisioning + n_resuming

        # How many do we need to start right now?
        if n_in_flight < config.base_instances:
            needed = config.base_instances - n_in_flight
        elif (utilization >= config.provision_threshold
              and n_provisioning == 0 and n_resuming == 0):
            needed = 1
        else:
            needed = 0

        for _ in range(needed):
            # Prefer resuming a suspended instance (faster) over creating a new one
            decommissioned_inst = None
            with self.pool._lock:
                for inst in self.pool._instances.values():
                    if inst.state == InstanceState.DECOMMISSIONED:
                        decommissioned_inst = inst
                        break

            reason = (
                f"baseline fill ({n_in_flight + 1}/{config.base_instances})"
                if n_in_flight < config.base_instances
                else f"utilization at {utilization:.0%}"
            )

            if decommissioned_inst is not None:
                t = threading.Thread(
                    target=self._resume_instance,
                    args=(decommissioned_inst, config),
                    daemon=True,
                )
                t.start()
            else:
                name = self.pool.next_instance_name()
                inst = InstanceRecord(
                    name=name,
                    state=InstanceState.PROVISIONING,
                    compute_family=config.instance_size,
                )
                self.pool.add_instance(inst)
                self.pool.log_event(
                    "INSTANCE_PROVISIONING",
                    f"Provisioning {name} ({config.instance_size}) — {reason}",
                    name,
                )
                t = threading.Thread(
                    target=self._provision_instance,
                    args=(inst, config),
                    daemon=True,
                )
                t.start()
            n_in_flight += 1

    def _provision_instance(self, inst: InstanceRecord, config: PoolConfig) -> None:
        """Call stored procedure to CREATE POSTGRES INSTANCE and store credentials."""
        try:
            creds = create_instance_sp(
                self._sf_conn,
                self._sf_lock,
                inst.name,
                config.instance_size,
                POOL_STORAGE_GB,
                POOL_NETWORK_POLICY,
            )
            if creds.get("error"):
                raise RuntimeError(creds["error"])
            # Store credentials; state stays PROVISIONING until poll confirms READY
            self.pool.update_instance_creds(
                inst.name,
                creds["host"],
                creds["user"],
                creds["password"],
                creds.get("ssl_cert", ""),
            )
            self.pool.log_event(
                "INSTANCE_CREATED",
                f"Instance {inst.name} created — waiting for READY state",
                inst.name,
            )
        except Exception as exc:
            self.pool.log_event(
                "ERROR",
                f"Failed to provision {inst.name}: {exc}",
                inst.name,
            )
            self.pool.remove_instance(inst.name)

    def _maybe_scale_down(self, config: PoolConfig) -> None:
        """
        Suspend an idle READY instance when:
          - utilization <= decommission_threshold, AND
          - number of READY instances > base_instances
        """
        utilization = self.pool.get_utilization()
        n_ready = self.pool.count_by_state(InstanceState.READY)

        if (
            utilization <= config.decommission_threshold
            and n_ready > config.base_instances
        ):
            idle_name = self.pool.get_idle_ready_instance()
            if idle_name:
                self.pool.set_instance_state(idle_name, InstanceState.DRAINING)
                self.pool.log_event(
                    "INSTANCE_DRAINING",
                    f"Suspending idle instance {idle_name} — "
                    f"utilization at {utilization:.0%}, "
                    f"{n_ready} ready > {config.base_instances} base",
                    idle_name,
                )
                t = threading.Thread(
                    target=self._decommission_instance,
                    args=(idle_name,),
                    daemon=True,
                )
                t.start()

    def _decommission_instance(self, name: str) -> None:
        try:
            suspend_instance_sp(self._sf_conn, self._sf_lock, name)
            self.pool.set_instance_state(name, InstanceState.DECOMMISSIONED)
            self.pool.log_event(
                "INSTANCE_DECOMMISSIONED",
                f"Instance {name} suspended",
                name,
            )
        except Exception as exc:
            self.pool.log_event(
                "ERROR",
                f"Failed to suspend {name}: {exc}",
                name,
            )
            # Put it back so it's not stuck in DRAINING
            self.pool.set_instance_state(name, InstanceState.READY)
