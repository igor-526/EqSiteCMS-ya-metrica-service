from dataclasses import dataclass
from typing import Literal, Protocol

ProgressKind = Literal["worker_ready", "lease", "checkpoint", "completion"]
TaskKind = Literal["worker", "parse", "cleanup", "merge", "dispatch", "replay"]
WorkerProgressState = Literal["idle", "progressing", "stalled", "unknown"]
WorkerConsumerState = Literal["connected", "reconnecting", "disconnected", "unknown"]
QueueName = Literal["ya_metrica", "ya_metrica_cleanup", "ya_metrica_merge"]

CANONICAL_QUEUES: tuple[QueueName, ...] = ("ya_metrica", "ya_metrica_cleanup", "ya_metrica_merge")
PROGRESS_STATES: tuple[WorkerProgressState, ...] = ("idle", "progressing", "stalled", "unknown")
CONSUMER_STATES: tuple[WorkerConsumerState, ...] = ("connected", "reconnecting", "disconnected", "unknown")


class RuntimeHealthDependenciesProtocol(Protocol):
    def consumer_ready(self) -> bool: ...

    async def check_postgres(self) -> bool: ...

    async def check_redis(self) -> bool: ...


class WorkerProgressRecorderProtocol(Protocol):
    def record_progress(
        self,
        *,
        kind: ProgressKind,
        task_kind: TaskKind,
        active_task: bool,
        lease_seconds: int | None = None,
    ) -> None: ...


@dataclass(frozen=True)
class QueueMetricSample:
    queue: QueueName
    depth: int
    oldest_age_seconds: float | None


@dataclass(frozen=True)
class WorkerProgressSnapshot:
    source_up: bool
    kind: ProgressKind | None = None
    task_kind: TaskKind | None = None
    updated_at: float | None = None
    active_task: bool = False
    lease_expires_at: float | None = None
    completed_total: int | None = None


@dataclass(frozen=True)
class WorkerConsumerSnapshot:
    source_up: bool
    state: WorkerConsumerState = "unknown"
    updated_at: float | None = None
    reconnect_errors: int | None = None


@dataclass(frozen=True)
class WorkerOomSnapshot:
    source_up: bool
    cgroup_oom: int | None = None
    cgroup_oom_kill: int | None = None
    sigkill_unverified: int | None = None
    sigkill_source_up: bool = False


@dataclass(frozen=True)
class ApiMemorySnapshot:
    source_up: bool
    rss_bytes: int | None = None
    rss_peak_bytes: int | None = None
    cgroup_current_bytes: int | None = None
    cgroup_working_set_bytes: int | None = None
    cgroup_limit_bytes: int | None = None
    cgroup_oom: int | None = None
    cgroup_oom_kill: int | None = None


@dataclass(frozen=True)
class ApiNatsTelemetrySnapshot:
    source_up: bool
    parse_reconnect_errors: int = 0
    maintenance_reconnect_errors: int | None = None


@dataclass(frozen=True)
class RuntimeMetricsSnapshot:
    collected_at: float
    redis_queue_source_up: bool
    queues: tuple[QueueMetricSample, ...]
    worker_progress: WorkerProgressSnapshot
    worker_consumer: WorkerConsumerSnapshot
    worker_oom: WorkerOomSnapshot
    api_memory: ApiMemorySnapshot
    api_nats: ApiNatsTelemetrySnapshot


class RuntimeMetricsCollectorProtocol(Protocol):
    async def collect(self) -> RuntimeMetricsSnapshot: ...
