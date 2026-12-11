import asyncio
import json
import math
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeGuard, cast

from redis import Redis as SyncRedis
from redis.asyncio import Redis as AsyncRedis

from core.protocols.runtime_health import (
    CANONICAL_QUEUES,
    ApiMemorySnapshot,
    ApiNatsTelemetrySnapshot,
    ProgressKind,
    QueueMetricSample,
    QueueName,
    RuntimeMetricsSnapshot,
    TaskKind,
    WorkerConsumerSnapshot,
    WorkerConsumerState,
    WorkerOomSnapshot,
    WorkerProgressSnapshot,
)

MAX_QUEUE_METADATA_BYTES = 65536
_VALID_PROGRESS_KINDS = frozenset({"worker_ready", "lease", "checkpoint", "completion"})
_VALID_TASK_KINDS = frozenset({"worker", "parse", "cleanup", "merge", "dispatch", "replay"})
_VALID_CONSUMER_STATES = frozenset({"connected", "reconnecting", "disconnected"})


@dataclass(frozen=True)
class RuntimeTelemetryKeys:
    progress: str
    consumer: str
    oom: str


def runtime_telemetry_keys(prefix: str = "") -> RuntimeTelemetryKeys:
    return RuntimeTelemetryKeys(
        progress=f"{prefix}ya-metrica:runtime:worker:progress",
        consumer=f"{prefix}ya-metrica:runtime:worker:consumer",
        oom=f"{prefix}ya-metrica:runtime:worker:oom",
    )


def _is_finite_number(value: Any) -> TypeGuard[int | float]:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _is_non_negative_int(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _parse_timestamp(value: Any) -> float | None:
    if _is_finite_number(value):
        return float(value) if value >= 0 else None
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        timestamp = parsed.timestamp()
        return timestamp if math.isfinite(timestamp) and timestamp >= 0 else None
    return None


def extract_message_enqueued_at(
    raw: bytes | str | None,
    *,
    max_bytes: int = MAX_QUEUE_METADATA_BYTES,
) -> float | None:
    """Safely parse only timestamp metadata from a single Kombu JSON message."""
    if raw is None:
        return None
    if isinstance(raw, bytes):
        if len(raw) > max_bytes:
            return None
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    elif isinstance(raw, str):
        if len(raw.encode("utf-8")) > max_bytes:
            return None
        text = raw
    else:
        return None
    try:
        envelope = json.loads(text)
    except ValueError:
        return None
    if not isinstance(envelope, dict):
        return None
    headers = envelope.get("headers")
    if isinstance(headers, dict):
        for field in ("enqueued_at", "timestamp"):
            ts = _parse_timestamp(headers.get(field))
            if ts is not None:
                return ts
    properties = envelope.get("properties")
    if isinstance(properties, dict):
        ts = _parse_timestamp(properties.get("timestamp"))
        if ts is not None:
            return ts
    return None


def _decode_json_dict(raw: bytes | str | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def parse_worker_progress(raw: bytes | str | None) -> WorkerProgressSnapshot:
    payload = _decode_json_dict(raw)
    if payload is None:
        return WorkerProgressSnapshot(source_up=False)
    kind = payload.get("kind")
    task_kind = payload.get("task_kind")
    updated_at = payload.get("updated_at")
    active_task = payload.get("active_task")
    if kind not in _VALID_PROGRESS_KINDS or task_kind not in _VALID_TASK_KINDS:
        return WorkerProgressSnapshot(source_up=False)
    if not _is_finite_number(updated_at) or not isinstance(active_task, bool):
        return WorkerProgressSnapshot(source_up=False)
    lease_expires = payload.get("lease_expires_at")
    lease_expires_at = float(lease_expires) if _is_finite_number(lease_expires) else None
    completed = payload.get("completed_total")
    completed_total = int(completed) if _is_non_negative_int(completed) else None
    return WorkerProgressSnapshot(
        source_up=True,
        kind=cast(ProgressKind, kind),
        task_kind=cast(TaskKind, task_kind),
        updated_at=float(updated_at),
        active_task=active_task,
        lease_expires_at=lease_expires_at,
        completed_total=completed_total,
    )


def parse_worker_consumer(raw: bytes | str | None) -> WorkerConsumerSnapshot:
    payload = _decode_json_dict(raw)
    if payload is None:
        return WorkerConsumerSnapshot(source_up=False, state="unknown")
    state = payload.get("state")
    updated_at = payload.get("updated_at")
    reconnect_errors = payload.get("reconnect_errors")
    if state not in _VALID_CONSUMER_STATES:
        return WorkerConsumerSnapshot(source_up=False, state="unknown")
    if not _is_finite_number(updated_at) or not _is_non_negative_int(reconnect_errors):
        return WorkerConsumerSnapshot(source_up=False, state="unknown")
    return WorkerConsumerSnapshot(
        source_up=True,
        state=cast(WorkerConsumerState, state),
        updated_at=float(updated_at),
        reconnect_errors=int(reconnect_errors),
    )


def parse_worker_oom(raw: bytes | str | None) -> WorkerOomSnapshot:
    payload = _decode_json_dict(raw)
    if payload is None:
        return WorkerOomSnapshot(source_up=False)
    sigkill = payload.get("child_sigkill_unverified")
    if _is_non_negative_int(sigkill):
        sigkill_source_up = True
        sigkill_unverified: int | None = int(sigkill)
    else:
        sigkill_source_up = False
        sigkill_unverified = None
    source_available = payload.get("source_available") is True
    cgroup_oom = payload.get("cgroup_oom")
    cgroup_oom_kill = payload.get("cgroup_oom_kill")
    if source_available and _is_non_negative_int(cgroup_oom) and _is_non_negative_int(cgroup_oom_kill):
        return WorkerOomSnapshot(
            source_up=True,
            cgroup_oom=int(cgroup_oom),
            cgroup_oom_kill=int(cgroup_oom_kill),
            sigkill_unverified=sigkill_unverified,
            sigkill_source_up=sigkill_source_up,
        )
    return WorkerOomSnapshot(
        source_up=False,
        sigkill_unverified=sigkill_unverified,
        sigkill_source_up=sigkill_source_up,
    )


def read_proc_status_memory(proc_status_path: Path = Path("/proc/self/status")) -> tuple[int | None, int | None]:
    rss_bytes: int | None = None
    peak_bytes: int | None = None
    try:
        content = proc_status_path.read_text(encoding="utf-8")
    except OSError:
        return None, None
    for line in content.splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                rss_bytes = int(parts[1]) * 1024
        elif line.startswith("VmHWM:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                peak_bytes = int(parts[1]) * 1024
    return rss_bytes, peak_bytes


def resolve_cgroup_v2_dir(
    proc_cgroup_path: Path = Path("/proc/self/cgroup"),
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> Path | None:
    try:
        lines = proc_cgroup_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in lines:
        if line.startswith("0::"):
            rel = line[3:].lstrip("/")
            candidate = cgroup_root / rel if rel else cgroup_root
            if (candidate / "memory.events").exists() or (candidate / "memory.current").exists():
                return candidate
    if (cgroup_root / "memory.events").exists() or (cgroup_root / "memory.current").exists():
        return cgroup_root
    return None


def read_cgroup_v2_oom_events(cgroup_dir: Path | None) -> tuple[bool, int | None, int | None]:
    if cgroup_dir is None:
        return False, None, None
    events_path = cgroup_dir / "memory.events"
    try:
        lines = events_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return False, None, None
    oom: int | None = None
    oom_kill: int | None = None
    for line in lines:
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit():
            if parts[0] == "oom":
                oom = int(parts[1])
            elif parts[0] == "oom_kill":
                oom_kill = int(parts[1])
    if oom is None or oom_kill is None:
        return False, None, None
    return True, oom, oom_kill


def read_api_memory_snapshot(
    *,
    proc_status_path: Path = Path("/proc/self/status"),
    proc_cgroup_path: Path = Path("/proc/self/cgroup"),
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> ApiMemorySnapshot:
    rss_bytes, peak_bytes = read_proc_status_memory(proc_status_path)
    cgroup_dir = resolve_cgroup_v2_dir(proc_cgroup_path, cgroup_root)
    cgroup_current: int | None = None
    cgroup_working_set: int | None = None
    cgroup_limit: int | None = None
    cgroup_oom: int | None = None
    cgroup_oom_kill: int | None = None
    if cgroup_dir is not None:
        try:
            current_raw = (cgroup_dir / "memory.current").read_text(encoding="utf-8").strip()
            if current_raw.isdigit():
                cgroup_current = int(current_raw)
        except OSError:
            pass
        if cgroup_current is not None:
            inactive_file = 0
            try:
                for line in (cgroup_dir / "memory.stat").read_text(encoding="utf-8").splitlines():
                    parts = line.split()
                    if len(parts) == 2 and parts[0] == "inactive_file" and parts[1].isdigit():
                        inactive_file = int(parts[1])
                        break
                cgroup_working_set = max(0, cgroup_current - inactive_file)
            except OSError:
                cgroup_working_set = None
        try:
            max_raw = (cgroup_dir / "memory.max").read_text(encoding="utf-8").strip()
            if max_raw.isdigit():
                cgroup_limit = int(max_raw)
        except OSError:
            pass
        available, oom, oom_kill = read_cgroup_v2_oom_events(cgroup_dir)
        if available:
            cgroup_oom = oom
            cgroup_oom_kill = oom_kill
    source_up = rss_bytes is not None or cgroup_current is not None
    return ApiMemorySnapshot(
        source_up=source_up,
        rss_bytes=rss_bytes,
        rss_peak_bytes=peak_bytes,
        cgroup_current_bytes=cgroup_current,
        cgroup_working_set_bytes=cgroup_working_set,
        cgroup_limit_bytes=cgroup_limit,
        cgroup_oom=cgroup_oom,
        cgroup_oom_kill=cgroup_oom_kill,
    )


class WorkerRuntimeTelemetryPublisher:
    """Best-effort fixed-TTL Redis DB 5 telemetry publisher for Celery workers."""

    def __init__(
        self,
        *,
        redis_url: str | Callable[[], str],
        ttl_seconds: int = 600,
        key_prefix: str = "",
        clock: Callable[[], float] = time.time,
        cgroup_dir_resolver: Callable[[], Path | None] = resolve_cgroup_v2_dir,
        oom_reader: Callable[[Path | None], tuple[bool, int | None, int | None]] = read_cgroup_v2_oom_events,
        redis_factory: Callable[[str], SyncRedis] | None = None,
    ) -> None:
        if ttl_seconds < 1:
            raise ValueError("ttl_seconds must be positive")
        self._redis_url = redis_url
        self._ttl_seconds = ttl_seconds
        self._keys = runtime_telemetry_keys(key_prefix)
        self._clock = clock
        self._cgroup_dir_resolver = cgroup_dir_resolver
        self._oom_reader = oom_reader
        self._redis_factory = redis_factory
        self._lock = threading.Lock()
        self._completed_total = 0
        self._reconnect_errors = 0
        self._consumer_state: WorkerConsumerState = "disconnected"
        self._consumer_dirty = False
        self._sigkill_unverified = 0
        self._last_cgroup_oom: int | None = None
        self._last_cgroup_oom_kill: int | None = None

    @property
    def keys(self) -> RuntimeTelemetryKeys:
        return self._keys

    @property
    def reconnect_errors(self) -> int:
        with self._lock:
            return self._reconnect_errors

    def note_reconnect_error(self) -> None:
        """Non-blocking increment safe for Kombu Hub / Redis transport callbacks."""
        with self._lock:
            self._reconnect_errors += 1
            self._consumer_state = "reconnecting"
            self._consumer_dirty = True

    def _open_redis(self) -> SyncRedis:
        url = self._redis_url() if callable(self._redis_url) else self._redis_url
        if self._redis_factory is not None:
            return self._redis_factory(url)
        return SyncRedis.from_url(url, socket_connect_timeout=0.5, socket_timeout=0.5)

    def _write_entries(self, entries: dict[str, dict[str, Any]]) -> bool:
        try:
            client = self._open_redis()
            try:
                pipe = client.pipeline(transaction=False)
                for key, payload in entries.items():
                    pipe.set(key, json.dumps(payload, separators=(",", ":")), ex=self._ttl_seconds)
                pipe.execute()
                return True
            finally:
                client.close()
        except Exception:
            return False

    def _snapshot_oom_payload(self, now: float) -> dict[str, Any]:
        available, oom, oom_kill = self._oom_reader(self._cgroup_dir_resolver())
        with self._lock:
            if available:
                self._last_cgroup_oom = oom
                self._last_cgroup_oom_kill = oom_kill
            sigkill = self._sigkill_unverified
        return {
            "source_available": available,
            "cgroup_oom": oom if available else None,
            "cgroup_oom_kill": oom_kill if available else None,
            "child_sigkill_unverified": sigkill,
            "updated_at": round(now, 3),
        }

    def record_worker_ready(self) -> bool:
        now = self._clock()
        with self._lock:
            self._consumer_state = "connected"
            self._consumer_dirty = False
            reconnect_errors = self._reconnect_errors
            completed_total = self._completed_total
        entries = {
            self._keys.consumer: {
                "state": "connected",
                "updated_at": round(now, 3),
                "reconnect_errors": reconnect_errors,
                "last_event": "worker_ready",
            },
            self._keys.progress: {
                "kind": "worker_ready",
                "task_kind": "worker",
                "updated_at": round(now, 3),
                "active_task": False,
                "lease_expires_at": None,
                "completed_total": completed_total,
            },
            self._keys.oom: self._snapshot_oom_payload(now),
        }
        return self._write_entries(entries)

    def record_worker_shutdown(self) -> bool:
        now = self._clock()
        with self._lock:
            self._consumer_state = "disconnected"
            self._consumer_dirty = False
            reconnect_errors = self._reconnect_errors
        entries = {
            self._keys.consumer: {
                "state": "disconnected",
                "updated_at": round(now, 3),
                "reconnect_errors": reconnect_errors,
                "last_event": "worker_shutdown",
            },
            self._keys.oom: self._snapshot_oom_payload(now),
        }
        return self._write_entries(entries)

    def record_consumer_event(self, *, state: WorkerConsumerState, event: str) -> bool:
        if state not in _VALID_CONSUMER_STATES:
            raise ValueError("Invalid worker consumer state")
        now = self._clock()
        with self._lock:
            self._consumer_state = state
            self._consumer_dirty = False
            reconnect_errors = self._reconnect_errors
        return self._write_entries(
            {
                self._keys.consumer: {
                    "state": state,
                    "updated_at": round(now, 3),
                    "reconnect_errors": reconnect_errors,
                    "last_event": event,
                }
            }
        )

    def record_progress(
        self,
        *,
        kind: ProgressKind,
        task_kind: TaskKind,
        active_task: bool,
        lease_seconds: int | None = None,
    ) -> None:
        now = self._clock()
        with self._lock:
            if kind == "completion":
                self._completed_total += 1
            completed_total = self._completed_total
            flush_consumer = self._consumer_dirty or self._consumer_state != "connected"
            self._consumer_state = "connected"
            self._consumer_dirty = False
            reconnect_errors = self._reconnect_errors
        lease_expires_at = round(now + lease_seconds, 3) if active_task and lease_seconds else None
        entries: dict[str, dict[str, Any]] = {
            self._keys.progress: {
                "kind": kind,
                "task_kind": task_kind,
                "updated_at": round(now, 3),
                "active_task": active_task,
                "lease_expires_at": lease_expires_at,
                "completed_total": completed_total,
            }
        }
        if flush_consumer:
            entries[self._keys.consumer] = {
                "state": "connected",
                "updated_at": round(now, 3),
                "reconnect_errors": reconnect_errors,
                "last_event": "task_progress",
            }
        entries[self._keys.oom] = self._snapshot_oom_payload(now)
        self._write_entries(entries)

    def record_child_exit(self, *, exitcode: int | None) -> bool:
        """Record child exit: SIGKILL without cgroup OOM increment is never labeled proven OOM."""
        now = self._clock()
        available, oom, oom_kill = self._oom_reader(self._cgroup_dir_resolver())
        with self._lock:
            prev_kill = self._last_cgroup_oom_kill
            oom_kill_up = prev_kill is not None and oom_kill is not None and oom_kill > prev_kill
            oom_up = self._last_cgroup_oom is not None and oom is not None and oom > self._last_cgroup_oom
            oom_increased = all((available, oom is not None, oom_kill is not None, any((oom_kill_up, oom_up))))
            if available:
                self._last_cgroup_oom = oom
                self._last_cgroup_oom_kill = oom_kill
            if exitcode == -int(signal.SIGKILL) and not oom_increased:
                self._sigkill_unverified += 1
            sigkill = self._sigkill_unverified
        return self._write_entries(
            {
                self._keys.oom: {
                    "source_available": available,
                    "cgroup_oom": oom if available else None,
                    "cgroup_oom_kill": oom_kill if available else None,
                    "child_sigkill_unverified": sigkill,
                    "updated_at": round(now, 3),
                }
            }
        )


class RuntimeMetricsCollector:
    """Bounded async collector for GET /metrics; isolates failures per source."""

    def __init__(
        self,
        *,
        redis_url: str | Callable[[], str],
        nats_telemetry: Callable[[], ApiNatsTelemetrySnapshot],
        key_prefix: str = "",
        queues: tuple[QueueName, ...] = CANONICAL_QUEUES,
        clock: Callable[[], float] = time.time,
        memory_reader: Callable[[], ApiMemorySnapshot] = read_api_memory_snapshot,
        redis_timeout_seconds: float = 1.2,
    ) -> None:
        self._redis_url = redis_url
        self._nats_telemetry = nats_telemetry
        self._key_prefix = key_prefix
        self._keys = runtime_telemetry_keys(key_prefix)
        self._queues = queues
        self._clock = clock
        self._memory_reader = memory_reader
        self._redis_timeout = redis_timeout_seconds

    async def _collect_redis(
        self, now: float
    ) -> tuple[bool, tuple[QueueMetricSample, ...], WorkerProgressSnapshot, WorkerConsumerSnapshot, WorkerOomSnapshot]:
        url = self._redis_url() if callable(self._redis_url) else self._redis_url
        client = AsyncRedis.from_url(
            url,
            socket_connect_timeout=self._redis_timeout,
            socket_timeout=self._redis_timeout,
        )
        try:
            pipe = client.pipeline(transaction=False)
            for queue in self._queues:
                prefixed = f"{self._key_prefix}{queue}"
                pipe.llen(prefixed)
                pipe.lindex(prefixed, -1)
            pipe.get(self._keys.progress)
            pipe.get(self._keys.consumer)
            pipe.get(self._keys.oom)
            results = await pipe.execute()
        finally:
            await client.aclose()

        samples: list[QueueMetricSample] = []
        offset = 0
        for queue in self._queues:
            depth = int(results[offset])
            oldest_raw = results[offset + 1]
            offset += 2
            if depth == 0:
                oldest_age: float | None = 0.0
            else:
                enqueued_at = extract_message_enqueued_at(oldest_raw)
                oldest_age = max(0.0, now - enqueued_at) if enqueued_at is not None else None
            samples.append(QueueMetricSample(queue=queue, depth=depth, oldest_age_seconds=oldest_age))

        progress = parse_worker_progress(results[offset])
        consumer = parse_worker_consumer(results[offset + 1])
        oom = parse_worker_oom(results[offset + 2])
        return True, tuple(samples), progress, consumer, oom

    async def collect(self) -> RuntimeMetricsSnapshot:
        now = self._clock()
        redis_queue_up = False
        queues: tuple[QueueMetricSample, ...] = ()
        worker_progress = WorkerProgressSnapshot(source_up=False)
        worker_consumer = WorkerConsumerSnapshot(source_up=False, state="unknown")
        worker_oom = WorkerOomSnapshot(source_up=False)
        try:
            redis_queue_up, queues, worker_progress, worker_consumer, worker_oom = await self._collect_redis(now)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

        try:
            api_memory = self._memory_reader()
        except Exception:
            api_memory = ApiMemorySnapshot(source_up=False)

        try:
            api_nats = self._nats_telemetry()
        except Exception:
            api_nats = ApiNatsTelemetrySnapshot(source_up=False)

        return RuntimeMetricsSnapshot(
            collected_at=now,
            redis_queue_source_up=redis_queue_up,
            queues=queues,
            worker_progress=worker_progress,
            worker_consumer=worker_consumer,
            worker_oom=worker_oom,
            api_memory=api_memory,
            api_nats=api_nats,
        )


def resolve_worker_progress_recorder(celery_app: Any) -> WorkerRuntimeTelemetryPublisher | None:
    telemetry = getattr(celery_app, "_runtime_telemetry", None)
    return telemetry if isinstance(telemetry, WorkerRuntimeTelemetryPublisher) else None


class CheckpointProgressTaskRepository:
    """Transparent proxy that records real checkpoint progress without altering repository semantics."""

    def __init__(self, inner: Any, recorder: WorkerRuntimeTelemetryPublisher | None = None) -> None:
        self._inner = inner
        self._recorder = recorder

    @property
    def session(self) -> Any:
        return self._inner.session

    async def save_checkpoint(self, *args: Any, **kwargs: Any) -> Any:
        result = await self._inner.save_checkpoint(*args, **kwargs)
        if self._recorder is not None:
            lease_seconds = kwargs.get("lease_seconds")
            try:
                self._recorder.record_progress(
                    kind="checkpoint",
                    task_kind="parse",
                    active_task=True,
                    lease_seconds=lease_seconds if isinstance(lease_seconds, int) else None,
                )
            except Exception:
                pass
        return result

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def wrap_task_repository_for_checkpoints(task_repository: Any, recorder: Any) -> Any:
    if recorder is None:
        return task_repository
    return CheckpointProgressTaskRepository(task_repository, recorder)
