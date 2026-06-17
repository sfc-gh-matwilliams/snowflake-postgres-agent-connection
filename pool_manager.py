"""
Thread-safe pool state management for the Postgres Agent Pool.
"""

import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from threading import Lock
from typing import Optional

# ---------------------------------------------------------------------------
# Pool-level constants (not user-configurable via the UI)
# ---------------------------------------------------------------------------
POOL_STORAGE_GB = 10
POOL_NETWORK_POLICY = "PGPOOL_INGRESS_POLICY"


class InstanceState(str, Enum):
    PROVISIONING   = "PROVISIONING"
    RESUMING       = "RESUMING"       # ALTER ... RESUME in progress
    READY          = "READY"
    DRAINING       = "DRAINING"
    DECOMMISSIONED = "DECOMMISSIONED"
    SUSPENDED      = "SUSPENDED"


class SessionState(str, Enum):
    CONNECTING = "CONNECTING"
    ACTIVE = "ACTIVE"
    COMPLETING = "COMPLETING"


@dataclass
class SessionRecord:
    session_id: str
    db_name: str
    instance_name: str
    state: SessionState
    started_at: float
    target_duration: float
    queries_run: int = 0
    connect_time_ms: float = 0.0


@dataclass
class InstanceRecord:
    name: str
    state: InstanceState
    compute_family: str = "BURST_S"
    host: str = ""
    user: str = ""
    password: str = ""       # never exposed in snapshots
    ssl_cert_path: str = ""
    provisioned_at: float = field(default_factory=time.time)
    ready_at: float = 0.0
    sessions: dict = field(default_factory=dict)  # session_id -> SessionRecord

    def active_session_count(self) -> int:
        return sum(
            1 for s in self.sessions.values()
            if s.state in (SessionState.CONNECTING, SessionState.ACTIVE)
        )


@dataclass
class PoolConfig:
    base_instances: int = 2
    instance_size: str = "BURST_S"
    max_dbs_per_instance: int = 20
    provision_threshold: float = 0.70
    decommission_threshold: float = 0.20
    avg_session_length_secs: float = 30.0
    sessions_per_minute: float = 10.0
    # storage_size_gb and network_policy are hardcoded constants (see top of file)
    # query_intensity removed — workload is now a fixed realistic agent simulation


@dataclass
class PoolEvent:
    timestamp: float
    event_type: str
    message: str
    instance_name: str = ""


class PoolMetrics:
    """Rolling time-series metrics for charting."""

    def __init__(self, max_points: int = 120):
        self.timestamps: deque = deque(maxlen=max_points)
        self.utilization: deque = deque(maxlen=max_points)
        self.active_sessions: deque = deque(maxlen=max_points)
        self.active_instances: deque = deque(maxlen=max_points)
        self.session_create_times: deque = deque(maxlen=100)
        # Query latency — rolling window across all instances
        self.query_latencies: deque = deque(maxlen=200)         # wall-clock ms
        self.query_server_latencies: deque = deque(maxlen=200)  # server-side ms
        # Per-instance: name -> deque of (timestamp, wall_ms) tuples
        # maxlen=300 gives ~60–120s of history at typical query rates
        self.instance_latencies: dict[str, deque] = {}
        # Per-instance server-side latency (pure Postgres execution, no WAN)
        self.instance_server_latencies: dict[str, deque] = {}
        # Per-instance: name -> deque of (timestamp, active_backends) tuples
        # Polled every orchestrator tick; used for CPU pressure overlay
        self.instance_active_backends: dict[str, deque] = {}
        # Time-series latency percentiles (recorded on each tick alongside utilization)
        self.latency_timestamps: deque = deque(maxlen=max_points)
        self.latency_p50: deque = deque(maxlen=max_points)
        self.latency_p95: deque = deque(maxlen=max_points)
        # Timestamps of completed query batches — used to compute rolling QPS
        # QPS = count of entries within last 30 s / 30
        self.query_batch_times: deque = deque(maxlen=2000)


class PoolManager:
    """Thread-safe manager for the Postgres instance pool."""

    def __init__(self, config: PoolConfig):
        self._lock = Lock()
        self._config = config
        self._instances: dict[str, InstanceRecord] = {}
        self._events: deque[PoolEvent] = deque(maxlen=200)
        self.metrics = PoolMetrics()
        self._instance_counter = 0

    # ------------------------------------------------------------------ config

    def update_config(self, new_config: PoolConfig) -> None:
        with self._lock:
            self._config = new_config

    def get_config(self) -> PoolConfig:
        with self._lock:
            return self._config

    # --------------------------------------------------------------- instances

    def next_instance_name(self) -> str:
        with self._lock:
            self._instance_counter += 1
            return f"pgpool_{self._instance_counter:03d}"

    def add_instance(self, instance: InstanceRecord) -> None:
        with self._lock:
            self._instances[instance.name] = instance

    def get_instance(self, name: str) -> Optional[InstanceRecord]:
        with self._lock:
            return self._instances.get(name)

    def get_ready_instance_with_capacity(self) -> Optional[InstanceRecord]:
        """Return a READY instance that has available session slots, or None."""
        with self._lock:
            max_dbs = self._config.max_dbs_per_instance
            for inst in self._instances.values():
                if inst.state == InstanceState.READY:
                    if inst.active_session_count() < max_dbs:
                        return inst
            return None

    # ---------------------------------------------------------------- sessions

    def add_session(self, session: SessionRecord) -> None:
        with self._lock:
            inst = self._instances.get(session.instance_name)
            if inst:
                inst.sessions[session.session_id] = session

    def remove_session(self, instance_name: str, session_id: str) -> None:
        with self._lock:
            inst = self._instances.get(instance_name)
            if inst:
                inst.sessions.pop(session_id, None)

    # --------------------------------------------------------------- metrics

    def get_utilization(self) -> float:
        """Active sessions / total capacity across all READY instances."""
        with self._lock:
            max_dbs = self._config.max_dbs_per_instance
            ready = [i for i in self._instances.values() if i.state == InstanceState.READY]
            total_capacity = len(ready) * max_dbs
            if total_capacity == 0:
                return 0.0
            active = sum(i.active_session_count() for i in ready)
            return active / total_capacity

    def record_metrics(self) -> None:
        with self._lock:
            max_dbs = self._config.max_dbs_per_instance
            ready = [i for i in self._instances.values() if i.state == InstanceState.READY]
            total_capacity = len(ready) * max_dbs
            active = sum(i.active_session_count() for i in ready)
            util_pct = (active / total_capacity * 100) if total_capacity > 0 else 0.0

            self.metrics.timestamps.append(time.time())
            self.metrics.utilization.append(util_pct)
            self.metrics.active_sessions.append(active)
            self.metrics.active_instances.append(len(ready))

            # Snapshot latency percentiles from the rolling window
            latencies = sorted(self.metrics.query_latencies)
            if latencies:
                n = len(latencies)
                p50 = latencies[int(n * 0.50)]
                p95 = latencies[min(int(n * 0.95), n - 1)]
                self.metrics.latency_timestamps.append(time.time())
                self.metrics.latency_p50.append(p50)
                self.metrics.latency_p95.append(p95)

    def record_instance_stats(self, instance_name: str, active_backends: int) -> None:
        """Record a pg_stat_activity active-backend count for the given instance."""
        with self._lock:
            now = time.time()
            if instance_name not in self.metrics.instance_active_backends:
                self.metrics.instance_active_backends[instance_name] = deque(maxlen=300)
            self.metrics.instance_active_backends[instance_name].append(
                (now, active_backends)
            )

    def record_query_latency(
        self, instance_name: str, wall_ms: float, server_ms: float = 0.0
    ) -> None:
        """Record wall-clock and server-side latency for a query batch."""
        with self._lock:
            now = time.time()
            self.metrics.query_latencies.append(wall_ms)
            self.metrics.query_server_latencies.append(server_ms)
            self.metrics.query_batch_times.append(now)
            if instance_name not in self.metrics.instance_latencies:
                self.metrics.instance_latencies[instance_name] = deque(maxlen=300)
            self.metrics.instance_latencies[instance_name].append((now, wall_ms))
            if instance_name not in self.metrics.instance_server_latencies:
                self.metrics.instance_server_latencies[instance_name] = deque(maxlen=300)
            self.metrics.instance_server_latencies[instance_name].append((now, server_ms))

    # ------------------------------------------------------------------ events

    def log_event(self, event_type: str, message: str, instance_name: str = "") -> None:
        with self._lock:
            self._events.appendleft(
                PoolEvent(
                    timestamp=time.time(),
                    event_type=event_type,
                    message=message,
                    instance_name=instance_name,
                )
            )

    # --------------------------------------------------------------- snapshot

    def get_snapshot(self) -> dict:
        """
        Thread-safe, credential-free snapshot for UI rendering.
        Returns plain dicts — no InstanceRecord / SessionRecord objects.
        """
        with self._lock:
            instances_snap = {}
            for name, inst in self._instances.items():
                sessions_snap = {}
                for sid, sess in inst.sessions.items():
                    sessions_snap[sid] = {
                        "session_id": sess.session_id,
                        "db_name": sess.db_name,
                        "state": sess.state,
                        "started_at": sess.started_at,
                        "target_duration": sess.target_duration,
                        "queries_run": sess.queries_run,
                        "connect_time_ms": sess.connect_time_ms,
                    }
                instances_snap[name] = {
                    "name": inst.name,
                    "state": inst.state,
                    "compute_family": inst.compute_family,
                    "provisioned_at": inst.provisioned_at,
                    "ready_at": inst.ready_at,
                    "sessions": sessions_snap,
                    "active_count": inst.active_session_count(),
                }

            return {
                "instances": instances_snap,
                "events": list(self._events),
                "config": self._config,
                "metrics": {
                    "timestamps": list(self.metrics.timestamps),
                    "utilization": list(self.metrics.utilization),
                    "active_sessions": list(self.metrics.active_sessions),
                    "active_instances": list(self.metrics.active_instances),
                    "session_create_times": list(self.metrics.session_create_times),
                    "query_latencies": list(self.metrics.query_latencies),
                    "query_server_latencies": list(self.metrics.query_server_latencies),
                    "latency_timestamps": list(self.metrics.latency_timestamps),
                    "latency_p50": list(self.metrics.latency_p50),
                    "latency_p95": list(self.metrics.latency_p95),
                    "instance_latencies": {
                        name: list(samples)
                        for name, samples in self.metrics.instance_latencies.items()
                    },
                    "instance_server_latencies": {
                        name: list(samples)
                        for name, samples in self.metrics.instance_server_latencies.items()
                    },
                    "query_batch_times": list(self.metrics.query_batch_times),
                    "instance_active_backends": {
                        name: list(samples)
                        for name, samples in self.metrics.instance_active_backends.items()
                    },
                },
            }

    # ------------------------------------------------------------- bulk reads

    def get_provisioning_names(self) -> list[str]:
        with self._lock:
            return [
                n for n, i in self._instances.items()
                if i.state == InstanceState.PROVISIONING
            ]

    def count_by_state(self, state: InstanceState) -> int:
        with self._lock:
            return sum(1 for i in self._instances.values() if i.state == state)

    def set_instance_state(self, name: str, state: InstanceState) -> None:
        with self._lock:
            inst = self._instances.get(name)
            if inst:
                inst.state = state

    def set_instance_ready(self, name: str, host: str, user: str, password: str,
                           ssl_cert_path: str) -> None:
        with self._lock:
            inst = self._instances.get(name)
            if inst:
                inst.host = host
                inst.user = user
                inst.password = password
                inst.ssl_cert_path = ssl_cert_path
                inst.state = InstanceState.READY
                inst.ready_at = time.time()

    def update_instance_creds(self, name: str, host: str, user: str,
                              password: str, ssl_cert_path: str) -> None:
        with self._lock:
            inst = self._instances.get(name)
            if inst:
                inst.host = host
                inst.user = user
                inst.password = password
                inst.ssl_cert_path = ssl_cert_path

    def get_instance_creds(self, name: str) -> Optional[dict]:
        """Return credentials for an instance (for use in background threads)."""
        with self._lock:
            inst = self._instances.get(name)
            if inst:
                return {
                    "host": inst.host,
                    "user": inst.user,
                    "password": inst.password,
                    "ssl_cert_path": inst.ssl_cert_path,
                }
            return None

    def remove_instance(self, name: str) -> None:
        with self._lock:
            self._instances.pop(name, None)

    def get_idle_ready_instance(self) -> Optional[str]:
        """Return the name of a READY instance with zero active sessions, or None."""
        with self._lock:
            for inst in self._instances.values():
                if inst.state == InstanceState.READY and inst.active_session_count() == 0:
                    return inst.name
            return None
