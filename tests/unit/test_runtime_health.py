import asyncio
from contextlib import asynccontextmanager
from time import monotonic
from unittest.mock import AsyncMock, MagicMock

import pytest

from clients.runtime_health import RuntimeHealthAdapter
from core.services.runtime_health import RuntimeHealthService


@pytest.fixture
def dependencies():
    return MagicMock(
        consumer_ready=MagicMock(return_value=True),
        check_postgres=AsyncMock(return_value=True),
        check_redis=AsyncMock(return_value=True),
    )


async def test_ready_rechecks_consumer_after_dependencies(dependencies):
    service = RuntimeHealthService(dependencies=dependencies)
    assert await service.ready()
    dependencies.consumer_ready.side_effect = [True, False]
    assert not await service.ready()


@pytest.mark.parametrize("source", ["check_postgres", "check_redis"])
@pytest.mark.parametrize("failure", [False, ConnectionError("secret-connection")])
async def test_dependency_failure_is_not_ready(dependencies, source, failure):
    probe = getattr(dependencies, source)
    if failure is False:
        probe.return_value = False
    else:
        probe.side_effect = failure
    assert not await RuntimeHealthService(dependencies=dependencies).ready()


async def test_unavailable_consumer_does_not_start_dependency_work(dependencies):
    dependencies.consumer_ready.return_value = False
    assert not await RuntimeHealthService(dependencies=dependencies).ready()
    dependencies.check_postgres.assert_not_awaited()
    dependencies.check_redis.assert_not_awaited()


@pytest.mark.parametrize("cause", ["timeout", "cancel", "sibling_failure"])
async def test_probe_group_cancels_and_awaits_cleanup(dependencies, cause):
    started = asyncio.Event()
    cleaned = []

    async def blocked(source):
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            cleaned.append(source)

    async def postgres():
        await blocked("postgres")

    async def redis():
        await blocked("redis")

    dependencies.check_postgres.side_effect = postgres
    dependencies.check_redis.side_effect = redis
    if cause == "sibling_failure":

        async def fail():
            await started.wait()
            raise ConnectionError("secret")

        dependencies.check_redis.side_effect = fail
    before = set(asyncio.all_tasks())
    started_at = monotonic()
    probe = asyncio.create_task(RuntimeHealthService(dependencies=dependencies).ready())
    await started.wait()
    if cause == "cancel":
        probe.cancel()
        with pytest.raises(asyncio.CancelledError):
            await probe
    else:
        assert not await probe
    assert monotonic() - started_at < 2
    assert set(cleaned) == ({"postgres"} if cause == "sibling_failure" else {"postgres", "redis"})
    assert set(asyncio.all_tasks()) == before


@pytest.mark.parametrize("failure", [None, ConnectionError("secret"), asyncio.CancelledError()])
async def test_adapters_release_connections_on_success_failure_and_cancel(monkeypatch, failure):
    closed = []
    connection = AsyncMock()
    connection.scalar.return_value = 1
    connection.scalar.side_effect = failure

    @asynccontextmanager
    async def connect():
        try:
            yield connection
        finally:
            closed.append("postgres")

    redis = AsyncMock()
    redis.ping.return_value = True
    redis.ping.side_effect = failure
    factory = MagicMock(return_value=redis)
    monkeypatch.setattr("clients.runtime_health.Redis.from_url", factory)
    adapter = RuntimeHealthAdapter(
        engine=MagicMock(connect=connect), redis_url="redis://localhost:6379/5", consumer_ready=lambda: True
    )
    for check in (adapter.check_postgres, adapter.check_redis):
        if failure is None:
            assert await check()
        else:
            with pytest.raises(type(failure)):
                await check()
    assert closed == ["postgres"]
    redis.aclose.assert_awaited_once()


def _samples_by_name(payload: bytes) -> dict[str, list[tuple[dict[str, str], float]]]:
    from prometheus_client.parser import text_string_to_metric_families

    result: dict[str, list[tuple[dict[str, str], float]]] = {}
    for family in text_string_to_metric_families(payload.decode("utf-8")):
        for sample in family.samples:
            result.setdefault(sample.name, []).append((dict(sample.labels), float(sample.value)))
    return result


@pytest.mark.parametrize(
    "raw,expected",
    [
        (b'{"headers":{"enqueued_at":1700000000.5},"body":"secret-payload"}', 1700000000.5),
        ('{"headers":{"enqueued_at":"2026-12-10T09:00:00Z"}}', 1796893200.0),
        ('{"headers":{"timestamp":1700000010}}', 1700000010.0),
        ('{"properties":{"timestamp":1700000020}}', 1700000020.0),
        ('{"headers":{"enqueued_at":"2026-12-10T09:00:00"}}', 1796893200.0),
        ('{"headers":{"task":"metrica.dispatch_ready"}}', None),
        ('{"headers":{"enqueued_at":true}}', None),
        ('{"headers":{"enqueued_at":-5}}', None),
        ('{"headers":{"enqueued_at":"not-a-date"}}', None),
        (b"\xff\xfe", None),
        ("not-json", None),
        ("[]", None),
        (None, None),
        (12345, None),
    ],
)
def test_extract_message_enqueued_at_is_safe_and_bounded(raw, expected):
    from clients.runtime_metrics import extract_message_enqueued_at

    assert extract_message_enqueued_at(raw) == expected


def test_extract_message_enqueued_at_rejects_oversized_payload():
    from clients.runtime_metrics import extract_message_enqueued_at

    oversized_bytes = b'{"headers":{"enqueued_at":1700000000},"body":"' + (b"x" * 70000) + b'"}'
    oversized_str = oversized_bytes.decode("utf-8")
    assert extract_message_enqueued_at(oversized_bytes) is None
    assert extract_message_enqueued_at(oversized_str) is None


def test_worker_progress_state_machine_distinguishes_idle_progressing_stalled_and_unknown():
    from core.protocols.runtime_health import (
        ApiMemorySnapshot,
        ApiNatsTelemetrySnapshot,
        QueueMetricSample,
        RuntimeMetricsSnapshot,
        WorkerConsumerSnapshot,
        WorkerOomSnapshot,
        WorkerProgressSnapshot,
    )
    from core.services.runtime_health import classify_worker_progress_state

    def make_snap(
        *,
        now=1000.0,
        redis_up=True,
        depth=0,
        oldest_age=0.0,
        progress_up=True,
        updated_at=800.0,
        active_task=False,
    ):
        return RuntimeMetricsSnapshot(
            collected_at=now,
            redis_queue_source_up=redis_up,
            queues=(
                QueueMetricSample(queue="ya_metrica", depth=depth, oldest_age_seconds=oldest_age),
                QueueMetricSample(queue="ya_metrica_cleanup", depth=0, oldest_age_seconds=0.0),
                QueueMetricSample(queue="ya_metrica_merge", depth=0, oldest_age_seconds=0.0),
            ),
            worker_progress=WorkerProgressSnapshot(
                source_up=progress_up,
                kind="completion",
                task_kind="parse",
                updated_at=updated_at,
                active_task=active_task,
                completed_total=3,
            ),
            worker_consumer=WorkerConsumerSnapshot(
                source_up=True, state="connected", updated_at=now, reconnect_errors=0
            ),
            worker_oom=WorkerOomSnapshot(source_up=False),
            api_memory=ApiMemorySnapshot(source_up=True, rss_bytes=1024),
            api_nats=ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=0),
        )

    # Empty queue with old progress (>120s) is IDLE, never stalled.
    assert classify_worker_progress_state(make_snap(depth=0, updated_at=700.0, active_task=False)) == "idle"
    # Long-running job with recent checkpoint (<120s) is PROGRESSING even with old queued backlog.
    snap_long = make_snap(depth=50, oldest_age=600.0, updated_at=950.0, active_task=True)
    assert classify_worker_progress_state(snap_long) == "progressing"
    # Active hung task with no checkpoint for >=120s is STALLED.
    snap_hung = make_snap(depth=0, oldest_age=0.0, updated_at=879.0, active_task=True)
    assert classify_worker_progress_state(snap_hung) == "stalled"
    # Previously idle worker + brand-new queued message (5s old) is NOT a false-positive stall.
    snap_new = make_snap(depth=1, oldest_age=5.0, updated_at=700.0, active_task=False)
    assert classify_worker_progress_state(snap_new) == "progressing"
    # Backlog waiting >=120s with no progress for >=120s -> STALLED (visible <=150s).
    snap_stall = make_snap(depth=10, oldest_age=125.0, updated_at=875.0, active_task=False)
    assert classify_worker_progress_state(snap_stall) == "stalled"
    # Backlog with unknown message timestamp falls back to progress age >= 120s -> STALLED.
    snap_nots = make_snap(depth=10, oldest_age=None, updated_at=870.0, active_task=False)
    assert classify_worker_progress_state(snap_nots) == "stalled"
    # Expired/missing progress or Redis outage -> UNKNOWN (never 0 / idle).
    assert classify_worker_progress_state(make_snap(progress_up=False)) == "unknown"
    assert classify_worker_progress_state(make_snap(redis_up=False)) == "unknown"


def test_worker_telemetry_publisher_fixed_ttl_keys_and_sigkill_vs_cgroup_oom():
    import json
    import signal

    from clients.runtime_metrics import (
        WorkerRuntimeTelemetryPublisher,
        parse_worker_consumer,
        parse_worker_oom,
        parse_worker_progress,
    )

    stored: dict[str, tuple[str, int]] = {}

    class FakePipe:
        def set(self, key, value, ex=None):
            stored[key] = (value, ex)

        def execute(self):
            return [True]

    class FakeRedis:
        def __init__(self):
            self.closed = False

        def pipeline(self, transaction=False):
            return FakePipe()

        def close(self):
            self.closed = True

    oom_readings = iter([(True, 0, 0), (True, 0, 0), (True, 1, 1), (False, None, None)])
    now = [1000.0]
    clients = []

    def factory(_url):
        client = FakeRedis()
        clients.append(client)
        return client

    pub = WorkerRuntimeTelemetryPublisher(
        redis_url="redis://127.0.0.1:6379/5",
        ttl_seconds=300,
        key_prefix="diag:",
        clock=lambda: now[0],
        cgroup_dir_resolver=lambda: None,
        oom_reader=lambda _dir: next(oom_readings),
        redis_factory=factory,
    )
    assert pub.record_worker_ready()
    assert set(stored.keys()) == {
        "diag:ya-metrica:runtime:worker:progress",
        "diag:ya-metrica:runtime:worker:consumer",
        "diag:ya-metrica:runtime:worker:oom",
    }
    assert all(ttl == 300 for _, ttl in stored.values())
    assert all(client.closed for client in clients)

    # SIGKILL without cgroup OOM increment is recorded ONLY as unverified SIGKILL, NOT proven OOM.
    now[0] = 1010.0
    assert pub.record_child_exit(exitcode=-int(signal.SIGKILL))
    oom_snap = parse_worker_oom(stored[pub.keys.oom][0])
    assert oom_snap.source_up is True
    assert oom_snap.cgroup_oom_kill == 0
    assert oom_snap.sigkill_unverified == 1

    # SIGKILL WITH cgroup OOM increment reports proven cgroup OOM without incrementing unverified SIGKILL.
    now[0] = 1020.0
    assert pub.record_child_exit(exitcode=-int(signal.SIGKILL))
    oom_snap2 = parse_worker_oom(stored[pub.keys.oom][0])
    assert oom_snap2.source_up is True
    assert oom_snap2.cgroup_oom_kill == 1
    assert oom_snap2.sigkill_unverified == 1

    # Reconnect error + progress flush updates consumer reconnect_errors and progress key.
    pub.note_reconnect_error()
    assert pub.reconnect_errors == 1
    now[0] = 1030.0
    pub.record_progress(kind="completion", task_kind="parse", active_task=False)
    cons_snap = parse_worker_consumer(stored[pub.keys.consumer][0])
    prog_snap = parse_worker_progress(stored[pub.keys.progress][0])
    assert cons_snap.source_up and cons_snap.state == "connected" and cons_snap.reconnect_errors == 1
    assert prog_snap.source_up and prog_snap.kind == "completion" and prog_snap.completed_total == 1
    # Last reading had cgroup unavailable -> source_up is False (never reported as 0 OOM).
    oom_snap3 = parse_worker_oom(stored[pub.keys.oom][0])
    assert oom_snap3.source_up is False and oom_snap3.cgroup_oom_kill is None
    # Verify no tenant/account/job fields exist in written JSON.
    for raw, _ in stored.values():
        payload = json.loads(raw)
        assert not any(k in payload for k in ("tenant", "account_id", "equestrian_id", "job_id", "token"))


def test_api_memory_and_cgroup_oom_are_strictly_isolated_from_worker_oom(tmp_path):
    from clients.runtime_metrics import read_api_memory_snapshot
    from core.protocols.runtime_health import (
        ApiNatsTelemetrySnapshot,
        QueueMetricSample,
        RuntimeMetricsSnapshot,
        WorkerConsumerSnapshot,
        WorkerOomSnapshot,
        WorkerProgressSnapshot,
    )
    from core.services.runtime_health import render_snapshot_prometheus

    status_file = tmp_path / "status"
    status_file.write_text("Name:\tpython\nVmHWM:\t2048 kB\nVmRSS:\t1024 kB\n", encoding="utf-8")
    cg_root = tmp_path / "cgroup"
    cg_dir = cg_root / "api"
    cg_dir.mkdir(parents=True)
    (cg_dir / "memory.current").write_text("4096\n", encoding="utf-8")
    (cg_dir / "memory.stat").write_text("inactive_file 1024\n", encoding="utf-8")
    (cg_dir / "memory.max").write_text("536870912\n", encoding="utf-8")
    (cg_dir / "memory.events").write_text("oom 2\noom_kill 5\n", encoding="utf-8")
    proc_cgroup = tmp_path / "proc_cgroup"
    proc_cgroup.write_text("0::/api\n", encoding="utf-8")

    api_mem = read_api_memory_snapshot(proc_status_path=status_file, proc_cgroup_path=proc_cgroup, cgroup_root=cg_root)
    assert api_mem.source_up is True
    assert api_mem.rss_bytes == 1024 * 1024
    assert api_mem.rss_peak_bytes == 2048 * 1024
    assert api_mem.cgroup_working_set_bytes == 3072
    assert api_mem.cgroup_limit_bytes == 536870912
    assert api_mem.cgroup_oom_kill == 5

    snap = RuntimeMetricsSnapshot(
        collected_at=1000.0,
        redis_queue_source_up=True,
        queues=(QueueMetricSample(queue="ya_metrica", depth=0, oldest_age_seconds=0.0),),
        worker_progress=WorkerProgressSnapshot(source_up=True, kind="completion", task_kind="parse", updated_at=995.0),
        worker_consumer=WorkerConsumerSnapshot(
            source_up=True, state="connected", updated_at=995.0, reconnect_errors=0
        ),
        worker_oom=WorkerOomSnapshot(source_up=False, sigkill_unverified=2, sigkill_source_up=True),
        api_memory=api_mem,
        api_nats=ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=3, maintenance_reconnect_errors=1),
    )
    payload, _ = render_snapshot_prometheus(snap)
    samples = _samples_by_name(payload)
    # API cgroup OOM is reported under api_cgroup_*, NEVER substituted for worker_child_oom!
    assert samples["ya_metrica_api_cgroup_oom_kill_events_total"] == [({}, 5.0)]
    assert "ya_metrica_worker_child_oom_kill_events_total" not in samples
    assert "ya_metrica_worker_child_oom_events_total" not in samples
    assert samples["ya_metrica_worker_child_sigkill_unverified_total"] == [({}, 2.0)]
    assert ({"source": "worker_child_oom"}, 0.0) in samples["ya_metrica_metrics_source_up"]
    # Strict label cardinality check: only allowed label keys exist.
    allowed_labels = {"source", "queue", "state", "component"}
    for entries in samples.values():
        for labels, _ in entries:
            assert set(labels.keys()).issubset(allowed_labels)


async def test_collector_uses_bounded_o1_pipeline_and_isolates_failures(monkeypatch):
    from clients.runtime_metrics import RuntimeMetricsCollector
    from core.protocols.runtime_health import ApiMemorySnapshot, ApiNatsTelemetrySnapshot
    from core.services.runtime_health import RuntimeMetricsService

    commands: list[tuple[str, tuple]] = []

    class FakePipe:
        def llen(self, key):
            commands.append(("llen", (key,)))

        def lindex(self, key, idx):
            commands.append(("lindex", (key, idx)))

        def get(self, key):
            commands.append(("get", (key,)))

        async def execute(self):
            return [
                3,
                b'{"headers":{"enqueued_at":860.0},"body":"SECRET_BODY_DO_NOT_LEAK"}',
                0,
                None,
                1,
                b'{"headers":{"task":"legacy_without_ts"}}',
                (
                    b'{"kind":"checkpoint","task_kind":"parse",'
                    b'"updated_at":870.0,"active_task":false,"completed_total":7}'
                ),
                b'{"state":"connected","updated_at":990.0,"reconnect_errors":2}',
                b'{"source_available":true,"cgroup_oom":1,"cgroup_oom_kill":1,"child_sigkill_unverified":0}',
            ]

    fake_redis = MagicMock()
    fake_redis.pipeline.return_value = FakePipe()
    fake_redis.aclose = AsyncMock()
    monkeypatch.setattr("clients.runtime_metrics.AsyncRedis.from_url", MagicMock(return_value=fake_redis))

    collector = RuntimeMetricsCollector(
        redis_url="redis://:SECRET_PASS@127.0.0.1:6379/5",
        nats_telemetry=lambda: ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=4),
        clock=lambda: 1000.0,
        memory_reader=lambda: ApiMemorySnapshot(source_up=True, rss_bytes=4096),
    )
    service = RuntimeMetricsService(collector=collector, stall_threshold_seconds=120)
    payload, _ = await service.render_prometheus()
    fake_redis.aclose.assert_awaited_once()
    # Strictly O(1) operations only: never LRANGE/KEYS/SCAN.
    assert all(cmd in {"llen", "lindex", "get"} for cmd, _ in commands)
    assert all(args[1] == -1 for cmd, args in commands if cmd == "lindex")
    assert b"SECRET_BODY_DO_NOT_LEAK" not in payload
    assert b"SECRET_PASS" not in payload

    samples = _samples_by_name(payload)
    assert ({"queue": "ya_metrica"}, 3.0) in samples["ya_metrica_queue_depth"]
    assert ({"queue": "ya_metrica"}, 140.0) in samples["ya_metrica_queue_oldest_age_seconds"]
    assert ({"queue": "ya_metrica_merge"}, 0.0) in samples["ya_metrica_queue_oldest_age_known"]
    # Unknown oldest age for ya_metrica_merge is omitted (NOT 0).
    merge_ages = [
        lbl for lbl, _ in samples["ya_metrica_queue_oldest_age_seconds"] if lbl == {"queue": "ya_metrica_merge"}
    ]
    assert not merge_ages
    assert ({"state": "stalled"}, 1.0) in samples["ya_metrica_worker_progress_state"]
    assert samples["ya_metrica_worker_stalled"] == [({}, 1.0)]
    assert samples["ya_metrica_worker_child_oom_kill_events_total"] == [({}, 1.0)]


async def test_collector_isolates_redis_memory_and_nats_outages(monkeypatch):
    from clients.runtime_metrics import RuntimeMetricsCollector
    from core.protocols.runtime_health import ApiMemorySnapshot, ApiNatsTelemetrySnapshot
    from core.services.runtime_health import RuntimeMetricsService

    # 1. Redis down -> api_memory & api_nats still succeed; unknown is NOT 0!
    fake_redis = MagicMock()
    fake_redis.pipeline.side_effect = ConnectionError("redis://:TOP_SECRET@host:6379/5")
    fake_redis.aclose = AsyncMock()
    monkeypatch.setattr("clients.runtime_metrics.AsyncRedis.from_url", MagicMock(return_value=fake_redis))

    collector = RuntimeMetricsCollector(
        redis_url="redis://:TOP_SECRET@127.0.0.1:6379/5",
        nats_telemetry=lambda: ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=2),
        clock=lambda: 1000.0,
        memory_reader=lambda: ApiMemorySnapshot(source_up=True, rss_bytes=8192),
    )
    payload, _ = await RuntimeMetricsService(collector=collector).render_prometheus()
    fake_redis.aclose.assert_awaited_once()
    assert b"TOP_SECRET" not in payload
    samples = _samples_by_name(payload)
    assert ({"source": "redis_queue"}, 0.0) in samples["ya_metrica_metrics_source_up"]
    assert ({"source": "worker_progress"}, 0.0) in samples["ya_metrica_metrics_source_up"]
    assert ({"source": "api_memory"}, 1.0) in samples["ya_metrica_metrics_source_up"]
    assert ({"source": "api_nats"}, 1.0) in samples["ya_metrica_metrics_source_up"]
    assert "ya_metrica_queue_depth" not in samples
    assert "ya_metrica_worker_stalled" not in samples
    assert ({"state": "unknown"}, 1.0) in samples["ya_metrica_worker_progress_state"]
    assert samples["ya_metrica_api_process_rss_bytes"] == [({}, 8192.0)]

    # 2. Memory and NATS readers raising -> isolated cleanly, valid exposition still returned.
    broken_collector = RuntimeMetricsCollector(
        redis_url="redis://:TOP_SECRET@127.0.0.1:6379/5",
        nats_telemetry=MagicMock(side_effect=RuntimeError("nats-secret")),
        memory_reader=MagicMock(side_effect=OSError("proc-secret")),
    )
    payload2, _ = await RuntimeMetricsService(collector=broken_collector).render_prometheus()
    assert b"nats-secret" not in payload2 and b"proc-secret" not in payload2
    samples2 = _samples_by_name(payload2)
    assert ({"source": "api_memory"}, 0.0) in samples2["ya_metrica_metrics_source_up"]
    assert ({"source": "api_nats"}, 0.0) in samples2["ya_metrica_metrics_source_up"]


async def test_metrics_service_timeout_falls_back_and_cancellation_propagates():
    from core.services.runtime_health import RuntimeMetricsService

    started = asyncio.Event()
    cleaned = asyncio.Event()

    class HangingCollector:
        async def collect(self):
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                cleaned.set()

    # Timeout -> valid unavailable exposition within timeout.
    service = RuntimeMetricsService(collector=HangingCollector(), timeout_seconds=0.05)
    payload, _ = await service.render_prometheus()
    assert cleaned.is_set()
    samples = _samples_by_name(payload)
    assert ({"state": "unknown"}, 1.0) in samples["ya_metrica_worker_progress_state"]
    assert "ya_metrica_worker_stalled" not in samples

    # External cancellation -> propagates cleanly and runs cleanup.
    started.clear()
    cleaned.clear()
    service2 = RuntimeMetricsService(collector=HangingCollector(), timeout_seconds=5.0)
    task = asyncio.create_task(service2.render_prometheus())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleaned.is_set()


async def test_checkpoint_task_repository_proxy_records_and_isolates_errors():
    from clients.runtime_metrics import CheckpointProgressTaskRepository

    inner = MagicMock()
    inner.session = object()
    inner.save_checkpoint = AsyncMock(return_value="saved")
    inner.other_method = MagicMock(return_value="ok")
    recorder = MagicMock()
    proxy = CheckpointProgressTaskRepository(inner, recorder)
    assert proxy.session is inner.session
    assert proxy.other_method() == "ok"
    assert await proxy.save_checkpoint("tid", lease_seconds=600) == "saved"
    recorder.record_progress.assert_called_once_with(
        kind="checkpoint", task_kind="parse", active_task=True, lease_seconds=600
    )
    # Recorder failure never breaks checkpoint commit.
    recorder.record_progress.side_effect = RuntimeError("redis-down")
    assert await proxy.save_checkpoint("tid", lease_seconds=600) == "saved"


def test_telemetry_parsers_and_readers_handle_missing_or_corrupt_inputs(tmp_path):
    from clients.runtime_metrics import (
        WorkerRuntimeTelemetryPublisher,
        parse_worker_consumer,
        parse_worker_oom,
        parse_worker_progress,
        read_api_memory_snapshot,
        read_cgroup_v2_oom_events,
        read_proc_status_memory,
        resolve_cgroup_v2_dir,
    )

    assert not parse_worker_progress(None).source_up
    assert not parse_worker_progress(b"\xff").source_up
    assert not parse_worker_progress("not-json").source_up
    assert not parse_worker_progress('{"kind":"bad"}').source_up
    assert not parse_worker_consumer(None).source_up
    assert not parse_worker_consumer('{"state":"bad"}').source_up
    assert not parse_worker_oom(None).source_up
    assert not parse_worker_oom('{"source_available":true,"cgroup_oom":"bad"}').source_up

    missing = tmp_path / "missing"
    assert read_proc_status_memory(missing) == (None, None)
    assert resolve_cgroup_v2_dir(missing, tmp_path) is None
    assert read_cgroup_v2_oom_events(None) == (False, None, None)
    assert read_cgroup_v2_oom_events(missing) == (False, None, None)
    partial_cg = tmp_path / "partial_cg"
    partial_cg.mkdir()
    (partial_cg / "memory.events").write_text("oom 1\n", encoding="utf-8")
    assert read_cgroup_v2_oom_events(partial_cg) == (False, None, None)
    assert (
        read_api_memory_snapshot(proc_status_path=missing, proc_cgroup_path=missing, cgroup_root=missing).source_up
        is False
    )

    with pytest.raises(ValueError):
        WorkerRuntimeTelemetryPublisher(redis_url="redis://127.0.0.1:6379/5", ttl_seconds=0)

    broken_pub = WorkerRuntimeTelemetryPublisher(
        redis_url="redis://127.0.0.1:6379/5",
        ttl_seconds=60,
        redis_factory=MagicMock(side_effect=ConnectionError("down")),
    )
    assert broken_pub.record_worker_shutdown() is False
    assert broken_pub.record_consumer_event(state="reconnecting", event="test") is False
    with pytest.raises(ValueError):
        broken_pub.record_consumer_event(state="unknown", event="bad")
