import asyncio
import time
from collections.abc import Iterator

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
from prometheus_client.registry import Collector

from core.protocols.runtime_health import (
    CONSUMER_STATES,
    PROGRESS_STATES,
    ApiMemorySnapshot,
    ApiNatsTelemetrySnapshot,
    RuntimeHealthDependenciesProtocol,
    RuntimeMetricsCollectorProtocol,
    RuntimeMetricsSnapshot,
    WorkerConsumerSnapshot,
    WorkerOomSnapshot,
    WorkerProgressSnapshot,
    WorkerProgressState,
)


class RuntimeHealthService:
    def __init__(self, *, dependencies: RuntimeHealthDependenciesProtocol) -> None:
        self._dependencies = dependencies

    async def ready(self) -> bool:
        try:
            async with asyncio.timeout(1.8):
                if not self._dependencies.consumer_ready():
                    return False
                async with asyncio.TaskGroup() as group:
                    postgres = group.create_task(self._dependencies.check_postgres())
                    redis = group.create_task(self._dependencies.check_redis())
                return postgres.result() and redis.result() and self._dependencies.consumer_ready()
        except Exception:
            return False


def unavailable_metrics_snapshot(collected_at: float | None = None) -> RuntimeMetricsSnapshot:
    return RuntimeMetricsSnapshot(
        collected_at=time.time() if collected_at is None else collected_at,
        redis_queue_source_up=False,
        queues=(),
        worker_progress=WorkerProgressSnapshot(source_up=False),
        worker_consumer=WorkerConsumerSnapshot(source_up=False, state="unknown"),
        worker_oom=WorkerOomSnapshot(source_up=False),
        api_memory=ApiMemorySnapshot(source_up=False),
        api_nats=ApiNatsTelemetrySnapshot(source_up=False),
    )


def classify_worker_progress_state(
    snapshot: RuntimeMetricsSnapshot,
    *,
    stall_threshold_seconds: int = 120,
) -> WorkerProgressState:
    progress = snapshot.worker_progress
    updated_at = progress.updated_at
    if not snapshot.redis_queue_source_up or not progress.source_up or updated_at is None:
        return "unknown"
    progress_age = max(0.0, snapshot.collected_at - updated_at)
    if snapshot.worker_progress.active_task:
        return "stalled" if progress_age >= stall_threshold_seconds else "progressing"
    total_depth = sum(sample.depth for sample in snapshot.queues)
    if total_depth == 0:
        return "idle"
    known_ages = [
        sample.oldest_age_seconds
        for sample in snapshot.queues
        if sample.depth > 0 and sample.oldest_age_seconds is not None
    ]
    stall_wait = min(progress_age, max(known_ages)) if known_ages else progress_age
    return "stalled" if stall_wait >= stall_threshold_seconds else "progressing"


class _RuntimeSnapshotCollector(Collector):
    def __init__(self, snapshot: RuntimeMetricsSnapshot, *, stall_threshold_seconds: int) -> None:
        self._snapshot = snapshot
        self._stall_threshold_seconds = stall_threshold_seconds

    def collect(self) -> Iterator[Metric]:
        snap = self._snapshot
        progress_state = classify_worker_progress_state(snap, stall_threshold_seconds=self._stall_threshold_seconds)
        consumer_state = snap.worker_consumer.state if snap.worker_consumer.source_up else "unknown"

        source_up = GaugeMetricFamily(
            "ya_metrica_metrics_source_up",
            "Availability of runtime telemetry sources (1=available, 0=unavailable/expired)",
            labels=["source"],
        )
        source_up.add_metric(["redis_queue"], 1.0 if snap.redis_queue_source_up else 0.0)
        source_up.add_metric(["worker_progress"], 1.0 if snap.worker_progress.source_up else 0.0)
        source_up.add_metric(["worker_consumer"], 1.0 if snap.worker_consumer.source_up else 0.0)
        source_up.add_metric(["worker_child_oom"], 1.0 if snap.worker_oom.source_up else 0.0)
        source_up.add_metric(["api_memory"], 1.0 if snap.api_memory.source_up else 0.0)
        source_up.add_metric(["api_nats"], 1.0 if snap.api_nats.source_up else 0.0)
        yield source_up

        if snap.redis_queue_source_up:
            queue_depth = GaugeMetricFamily(
                "ya_metrica_queue_depth",
                "Bounded O(1) Redis list length of canonical Celery queues",
                labels=["queue"],
            )
            oldest_age_known = GaugeMetricFamily(
                "ya_metrica_queue_oldest_age_known",
                "Whether oldest queue message age is known (1=known, 0=unknown timestamp)",
                labels=["queue"],
            )
            oldest_age = GaugeMetricFamily(
                "ya_metrica_queue_oldest_age_seconds",
                "Age in seconds of the oldest message in canonical Celery queues (omitted when unknown)",
                labels=["queue"],
            )
            for sample in snap.queues:
                queue_depth.add_metric([sample.queue], float(sample.depth))
                if sample.oldest_age_seconds is not None:
                    oldest_age_known.add_metric([sample.queue], 1.0)
                    oldest_age.add_metric([sample.queue], float(sample.oldest_age_seconds))
                else:
                    oldest_age_known.add_metric([sample.queue], 0.0)
            yield queue_depth
            yield oldest_age_known
            if oldest_age.samples:
                yield oldest_age

        progress_state_metric = GaugeMetricFamily(
            "ya_metrica_worker_progress_state",
            "Observed worker progress state (idle, progressing, stalled, unknown)",
            labels=["state"],
        )
        for state in PROGRESS_STATES:
            progress_state_metric.add_metric([state], 1.0 if state == progress_state else 0.0)
        yield progress_state_metric

        if progress_state != "unknown":
            stalled = GaugeMetricFamily(
                "ya_metrica_worker_stalled",
                "1 if non-empty backlog or active task has no progress for stall threshold, 0 otherwise",
            )
            stalled.add_metric([], 1.0 if progress_state == "stalled" else 0.0)
            yield stalled

        if snap.worker_progress.source_up and snap.worker_progress.updated_at is not None:
            progress_age = GaugeMetricFamily(
                "ya_metrica_worker_last_progress_age_seconds",
                "Seconds since the last real worker progress/checkpoint/completion event",
            )
            progress_age.add_metric([], max(0.0, snap.collected_at - snap.worker_progress.updated_at))
            yield progress_age

            active_task = GaugeMetricFamily(
                "ya_metrica_worker_active_task",
                "1 if worker currently holds an active claimed task, 0 otherwise",
            )
            active_task.add_metric([], 1.0 if snap.worker_progress.active_task else 0.0)
            yield active_task

            if snap.worker_progress.completed_total is not None:
                completed = CounterMetricFamily(
                    "ya_metrica_worker_tasks_completed",
                    "Completed worker tasks reported by the active worker process",
                )
                completed.add_metric([], float(snap.worker_progress.completed_total))
                yield completed

        consumer_state_metric = GaugeMetricFamily(
            "ya_metrica_worker_consumer_state",
            "Observed worker broker consumer state (connected, reconnecting, disconnected, unknown)",
            labels=["state"],
        )
        for c_state in CONSUMER_STATES:
            consumer_state_metric.add_metric([c_state], 1.0 if c_state == consumer_state else 0.0)
        yield consumer_state_metric

        if snap.worker_consumer.source_up:
            consumer_connected = GaugeMetricFamily(
                "ya_metrica_worker_consumer_connected",
                "1 if worker consumer reports connected state, 0 otherwise",
            )
            consumer_connected.add_metric([], 1.0 if consumer_state == "connected" else 0.0)
            yield consumer_connected

        reconnect_errors = CounterMetricFamily(
            "ya_metrica_reconnect_errors",
            "Observed transport reconnect/outage errors by fixed component",
            labels=["component"],
        )
        if snap.worker_consumer.source_up and snap.worker_consumer.reconnect_errors is not None:
            reconnect_errors.add_metric(["worker_redis_broker"], float(snap.worker_consumer.reconnect_errors))
        if snap.api_nats.source_up:
            reconnect_errors.add_metric(["api_nats_parse"], float(snap.api_nats.parse_reconnect_errors))
            if snap.api_nats.maintenance_reconnect_errors is not None:
                reconnect_errors.add_metric(
                    ["api_nats_maintenance"], float(snap.api_nats.maintenance_reconnect_errors)
                )
        if reconnect_errors.samples:
            yield reconnect_errors

        if snap.api_memory.source_up:
            if snap.api_memory.rss_bytes is not None:
                rss = GaugeMetricFamily("ya_metrica_api_process_rss_bytes", "API process VmRSS in bytes")
                rss.add_metric([], float(snap.api_memory.rss_bytes))
                yield rss
            if snap.api_memory.rss_peak_bytes is not None:
                rss_peak = GaugeMetricFamily("ya_metrica_api_process_rss_peak_bytes", "API process VmHWM in bytes")
                rss_peak.add_metric([], float(snap.api_memory.rss_peak_bytes))
                yield rss_peak
            if snap.api_memory.cgroup_current_bytes is not None:
                cg_cur = GaugeMetricFamily(
                    "ya_metrica_api_cgroup_memory_current_bytes",
                    "API container cgroup v2 memory.current in bytes",
                )
                cg_cur.add_metric([], float(snap.api_memory.cgroup_current_bytes))
                yield cg_cur
            if snap.api_memory.cgroup_working_set_bytes is not None:
                cg_ws = GaugeMetricFamily(
                    "ya_metrica_api_cgroup_memory_working_set_bytes",
                    "API container cgroup v2 working set (current - inactive_file) in bytes",
                )
                cg_ws.add_metric([], float(snap.api_memory.cgroup_working_set_bytes))
                yield cg_ws
            if snap.api_memory.cgroup_limit_bytes is not None:
                cg_lim = GaugeMetricFamily(
                    "ya_metrica_api_cgroup_memory_limit_bytes",
                    "API container cgroup v2 memory.max limit in bytes",
                )
                cg_lim.add_metric([], float(snap.api_memory.cgroup_limit_bytes))
                yield cg_lim
            if snap.api_memory.cgroup_oom is not None:
                api_oom = CounterMetricFamily(
                    "ya_metrica_api_cgroup_oom_events",
                    "API cgroup v2 memory.events oom count (API cgroup only, never worker OOM)",
                )
                api_oom.add_metric([], float(snap.api_memory.cgroup_oom))
                yield api_oom
            if snap.api_memory.cgroup_oom_kill is not None:
                api_oom_kill = CounterMetricFamily(
                    "ya_metrica_api_cgroup_oom_kill_events",
                    "API cgroup v2 memory.events oom_kill count (API cgroup only, never worker OOM)",
                )
                api_oom_kill.add_metric([], float(snap.api_memory.cgroup_oom_kill))
                yield api_oom_kill

        if snap.worker_oom.source_up:
            if snap.worker_oom.cgroup_oom is not None:
                w_oom = CounterMetricFamily(
                    "ya_metrica_worker_child_oom_events",
                    "Worker cgroup v2 memory.events oom count reported by worker",
                )
                w_oom.add_metric([], float(snap.worker_oom.cgroup_oom))
                yield w_oom
            if snap.worker_oom.cgroup_oom_kill is not None:
                w_oom_kill = CounterMetricFamily(
                    "ya_metrica_worker_child_oom_kill_events",
                    "Worker cgroup v2 memory.events oom_kill count reported by worker",
                )
                w_oom_kill.add_metric([], float(snap.worker_oom.cgroup_oom_kill))
                yield w_oom_kill

        if snap.worker_oom.sigkill_source_up and snap.worker_oom.sigkill_unverified is not None:
            sigkill = CounterMetricFamily(
                "ya_metrica_worker_child_sigkill_unverified",
                "Worker child SIGKILL exits without observed cgroup OOM evidence (not proven OOM)",
            )
            sigkill.add_metric([], float(snap.worker_oom.sigkill_unverified))
            yield sigkill


def render_snapshot_prometheus(
    snapshot: RuntimeMetricsSnapshot,
    *,
    stall_threshold_seconds: int = 120,
) -> tuple[bytes, str]:
    registry = CollectorRegistry()
    registry.register(_RuntimeSnapshotCollector(snapshot, stall_threshold_seconds=stall_threshold_seconds))
    return generate_latest(registry), CONTENT_TYPE_LATEST


def render_unavailable_prometheus(*, stall_threshold_seconds: int = 120) -> tuple[bytes, str]:
    return render_snapshot_prometheus(
        unavailable_metrics_snapshot(),
        stall_threshold_seconds=stall_threshold_seconds,
    )


class RuntimeMetricsService:
    def __init__(
        self,
        *,
        collector: RuntimeMetricsCollectorProtocol,
        stall_threshold_seconds: int = 120,
        timeout_seconds: float = 1.8,
    ) -> None:
        self._collector = collector
        self._stall_threshold_seconds = stall_threshold_seconds
        self._timeout_seconds = timeout_seconds

    async def render_prometheus(self) -> tuple[bytes, str]:
        try:
            async with asyncio.timeout(self._timeout_seconds):
                snapshot = await self._collector.collect()
        except asyncio.CancelledError:
            raise
        except Exception:
            snapshot = unavailable_metrics_snapshot()
        return render_snapshot_prometheus(snapshot, stall_threshold_seconds=self._stall_threshold_seconds)
