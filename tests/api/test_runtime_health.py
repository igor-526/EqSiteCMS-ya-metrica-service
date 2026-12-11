import asyncio
from pathlib import Path
from time import monotonic
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from core.services.runtime_health import RuntimeHealthService
from main import app

_SERVICE_ENV_PATH = Path(__file__).resolve().parents[2] / ".env"


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer ignored", "Cookie": "session=foreign"}])
@pytest.mark.parametrize("state", ["ready", "postgres_down", "redis_down", "consumer_down", "not_started", "timeout"])
async def test_public_readiness_and_unchanged_liveness(headers, state, monkeypatch, caplog):
    dependencies = MagicMock(
        consumer_ready=MagicMock(return_value=state != "consumer_down"),
        check_postgres=AsyncMock(return_value=True),
        check_redis=AsyncMock(return_value=True),
    )
    if state in {"postgres_down", "redis_down"}:
        getattr(
            dependencies, "check_postgres" if state == "postgres_down" else "check_redis"
        ).side_effect = ConnectionError("secret-db-password")
    if state == "timeout":

        async def hang():
            await asyncio.Event().wait()

        dependencies.check_postgres.side_effect = hang
    service = None if state == "not_started" else RuntimeHealthService(dependencies=dependencies)
    monkeypatch.setattr(app.state, "runtime_health", service, raising=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        started = monotonic()
        response = await client.get("/ready", headers=headers)
        assert monotonic() - started < 2
        health = await client.get("/health", headers=headers)
    assert response.status_code == (200 if state == "ready" else 503)
    assert response.json() == {"status": "ready" if state == "ready" else "not_ready"}
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert "secret" not in response.text + caplog.text


async def test_cancelled_http_readiness_releases_probe_dependencies(monkeypatch):
    started, cleaned = asyncio.Event(), asyncio.Event()

    async def probe():
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            cleaned.set()

    dependencies = MagicMock(
        consumer_ready=MagicMock(return_value=True), check_postgres=probe, check_redis=AsyncMock(return_value=True)
    )
    monkeypatch.setattr(app.state, "runtime_health", RuntimeHealthService(dependencies=dependencies), raising=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        request = asyncio.create_task(client.get("/ready"))
        await started.wait()
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
    assert cleaned.is_set()


def _parse_prometheus(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    from prometheus_client.parser import text_string_to_metric_families

    parsed: dict[str, list[tuple[dict[str, str], float]]] = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            parsed.setdefault(sample.name, []).append((dict(sample.labels), float(sample.value)))
    return parsed


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer secret-caller-token", "Cookie": "session=foreign-cookie-secret"}],
)
@pytest.mark.parametrize("mode", ["healthy", "redis_outage", "uninitialized"])
async def test_public_metrics_access_matrix_and_outage_resilience(headers, mode, monkeypatch, caplog):
    from core.protocols.runtime_health import (
        ApiMemorySnapshot,
        ApiNatsTelemetrySnapshot,
        QueueMetricSample,
        RuntimeMetricsSnapshot,
        WorkerConsumerSnapshot,
        WorkerOomSnapshot,
        WorkerProgressSnapshot,
    )
    from core.services.runtime_health import RuntimeMetricsService

    if mode == "uninitialized":
        service = None
    elif mode == "healthy":
        snap = RuntimeMetricsSnapshot(
            collected_at=1000.0,
            redis_queue_source_up=True,
            queues=(
                QueueMetricSample(queue="ya_metrica", depth=0, oldest_age_seconds=0.0),
                QueueMetricSample(queue="ya_metrica_cleanup", depth=0, oldest_age_seconds=0.0),
                QueueMetricSample(queue="ya_metrica_merge", depth=0, oldest_age_seconds=0.0),
            ),
            worker_progress=WorkerProgressSnapshot(
                source_up=True, kind="completion", task_kind="parse", updated_at=990.0, completed_total=4
            ),
            worker_consumer=WorkerConsumerSnapshot(
                source_up=True, state="connected", updated_at=990.0, reconnect_errors=0
            ),
            worker_oom=WorkerOomSnapshot(
                source_up=True, cgroup_oom=0, cgroup_oom_kill=0, sigkill_unverified=0, sigkill_source_up=True
            ),
            api_memory=ApiMemorySnapshot(source_up=True, rss_bytes=16384),
            api_nats=ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=0),
        )
        service = RuntimeMetricsService(collector=MagicMock(collect=AsyncMock(return_value=snap)))
    else:
        snap = RuntimeMetricsSnapshot(
            collected_at=1000.0,
            redis_queue_source_up=False,
            queues=(),
            worker_progress=WorkerProgressSnapshot(source_up=False),
            worker_consumer=WorkerConsumerSnapshot(source_up=False, state="unknown"),
            worker_oom=WorkerOomSnapshot(source_up=False),
            api_memory=ApiMemorySnapshot(source_up=True, rss_bytes=16384),
            api_nats=ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=1),
        )
        service = RuntimeMetricsService(collector=MagicMock(collect=AsyncMock(return_value=snap)))

    monkeypatch.setattr(app.state, "runtime_metrics", service, raising=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        started = monotonic()
        response = await client.get("/metrics", headers=headers)
        assert monotonic() - started < 2

    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]
    assert "www-authenticate" not in {k.lower() for k in response.headers}
    for secret in ("secret-caller-token", "foreign-cookie-secret"):
        assert secret not in response.text
        assert secret not in caplog.text

    parsed = _parse_prometheus(response.text)
    assert "ya_metrica_metrics_source_up" in parsed
    assert "ya_metrica_worker_progress_state" in parsed
    allowed_labels = {"source", "queue", "state", "component"}
    for entries in parsed.values():
        for labels, _ in entries:
            assert set(labels.keys()).issubset(allowed_labels)

    if mode == "healthy":
        assert ({"source": "redis_queue"}, 1.0) in parsed["ya_metrica_metrics_source_up"]
        assert ({"state": "idle"}, 1.0) in parsed["ya_metrica_worker_progress_state"]
        assert parsed["ya_metrica_worker_stalled"] == [({}, 0.0)]
    else:
        assert ({"source": "redis_queue"}, 0.0) in parsed["ya_metrica_metrics_source_up"]
        assert ({"state": "unknown"}, 1.0) in parsed["ya_metrica_worker_progress_state"]
        assert "ya_metrica_worker_stalled" not in parsed
        assert "ya_metrica_queue_depth" not in parsed


async def test_cancelled_http_metrics_releases_collector(monkeypatch):
    from core.services.runtime_health import RuntimeMetricsService

    started, cleaned = asyncio.Event(), asyncio.Event()

    class HangingCollector:
        async def collect(self):
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                cleaned.set()

    monkeypatch.setattr(
        app.state,
        "runtime_metrics",
        RuntimeMetricsService(collector=HangingCollector(), timeout_seconds=5.0),
        raising=False,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        request = asyncio.create_task(client.get("/metrics"))
        await started.wait()
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
    assert cleaned.is_set()


async def test_public_health_does_not_weaken_private_metrica_tasks_selector_boundary():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/api/metrica/tasks")
    assert response.status_code == 401


@pytest.mark.infrastructure
async def test_it_rh_real_redis_db5_progress_states_ttl_expiry_and_scrape(monkeypatch):
    import json
    import time
    from urllib.parse import urlsplit, urlunsplit
    from uuid import uuid4

    from dotenv import dotenv_values
    from redis import Redis as SyncRedis

    from clients.runtime_metrics import (
        RuntimeMetricsCollector,
        WorkerRuntimeTelemetryPublisher,
        runtime_telemetry_keys,
    )
    from core.protocols.runtime_health import ApiNatsTelemetrySnapshot
    from core.services.runtime_health import RuntimeMetricsService
    from settings import CelerySettings

    env_values = dotenv_values(_SERVICE_ENV_PATH)
    celery_kwargs = {
        k: v
        for k, v in env_values.items()
        if v is not None and k in {"REDIS_PASSWORD", "CELERY_APP_BROKER", "CELERY_APP_BACKEND"}
    }
    broker = urlsplit(CelerySettings(_env_file=None, **celery_kwargs).celery_app_broker)
    assert broker.hostname in {"eqsitecms-redis", "127.0.0.1", "localhost"}
    assert broker.port == 6379 and broker.path == "/5"
    creds = broker.netloc.rsplit("@", 1)[0] + "@" if "@" in broker.netloc else ""
    redis_url = urlunsplit(broker._replace(netloc=creds + "127.0.0.1:6379"))
    dead_redis_url = urlunsplit(broker._replace(netloc=creds + "127.0.0.1:1"))

    prefix = f"eqsite:runtime:rh:{uuid4().hex}:"
    keys = runtime_telemetry_keys(prefix)
    prefixed_queues = [f"{prefix}ya_metrica", f"{prefix}ya_metrica_cleanup", f"{prefix}ya_metrica_merge"]
    sync_client = SyncRedis.from_url(redis_url, socket_connect_timeout=1.5, socket_timeout=1.5)
    try:
        assert sync_client.ping() is True
        now = time.time()
        publisher = WorkerRuntimeTelemetryPublisher(
            redis_url=redis_url,
            ttl_seconds=60,
            key_prefix=prefix,
            clock=lambda: now,
            cgroup_dir_resolver=lambda: None,
            oom_reader=lambda _d: (False, None, None),
        )
        assert publisher.record_worker_ready()

        collector = RuntimeMetricsCollector(
            redis_url=redis_url,
            nats_telemetry=lambda: ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=0),
            key_prefix=prefix,
            clock=lambda: now + 5.0,
        )
        service = RuntimeMetricsService(collector=collector, stall_threshold_seconds=120)
        monkeypatch.setattr(app.state, "runtime_metrics", service, raising=False)

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # 1. Idle (empty queues, fresh progress)
            r_idle = await client.get("/metrics")
            assert r_idle.status_code == 200
            idle_samples = _parse_prometheus(r_idle.text)
            assert ({"state": "idle"}, 1.0) in idle_samples["ya_metrica_worker_progress_state"]
            assert idle_samples["ya_metrica_worker_stalled"] == [({}, 0.0)]

            # 2. Long-running job with recent checkpoint (<120s) + old queued backlog -> progressing (no false alarm)
            old_msg = json.dumps({"headers": {"enqueued_at": now - 300.0}, "body": "diagnostic-only"})
            sync_client.lpush(prefixed_queues[0], old_msg)
            publisher.record_progress(kind="checkpoint", task_kind="parse", active_task=True, lease_seconds=600)
            r_prog = await client.get("/metrics")
            prog_samples = _parse_prometheus(r_prog.text)
            assert ({"state": "progressing"}, 1.0) in prog_samples["ya_metrica_worker_progress_state"]
            assert prog_samples["ya_metrica_worker_stalled"] == [({}, 0.0)]

            # 3. Stalled backlog >=120s (detect <=150s)
            stale_collector = RuntimeMetricsCollector(
                redis_url=redis_url,
                nats_telemetry=lambda: ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=0),
                key_prefix=prefix,
                clock=lambda: now + 135.0,
            )
            monkeypatch.setattr(
                app.state,
                "runtime_metrics",
                RuntimeMetricsService(collector=stale_collector, stall_threshold_seconds=120),
                raising=False,
            )
            r_stall = await client.get("/metrics")
            stall_samples = _parse_prometheus(r_stall.text)
            assert ({"state": "stalled"}, 1.0) in stall_samples["ya_metrica_worker_progress_state"]
            assert stall_samples["ya_metrica_worker_stalled"] == [({}, 1.0)]
            assert ({"queue": "ya_metrica"}, 1.0) in stall_samples["ya_metrica_queue_depth"]

            # 4. Real Redis TTL expiry -> unknown (NEVER 0!)
            short_pub = WorkerRuntimeTelemetryPublisher(
                redis_url=redis_url,
                ttl_seconds=1,
                key_prefix=prefix,
                cgroup_dir_resolver=lambda: None,
                oom_reader=lambda _d: (False, None, None),
            )
            assert short_pub.record_worker_ready()
            await asyncio.sleep(1.5)
            monkeypatch.setattr(app.state, "runtime_metrics", service, raising=False)
            r_exp = await client.get("/metrics")
            exp_samples = _parse_prometheus(r_exp.text)
            assert ({"source": "worker_progress"}, 0.0) in exp_samples["ya_metrica_metrics_source_up"]
            assert ({"state": "unknown"}, 1.0) in exp_samples["ya_metrica_worker_progress_state"]
            assert "ya_metrica_worker_stalled" not in exp_samples

            # 5. Redis outage -> HTTP 200 with source_up=0 and unknown (no 500/400)
            outage_collector = RuntimeMetricsCollector(
                redis_url=dead_redis_url,
                nats_telemetry=lambda: ApiNatsTelemetrySnapshot(source_up=True, parse_reconnect_errors=0),
                key_prefix=prefix,
                redis_timeout_seconds=0.5,
            )
            monkeypatch.setattr(
                app.state,
                "runtime_metrics",
                RuntimeMetricsService(collector=outage_collector, stall_threshold_seconds=120),
                raising=False,
            )
            r_outage = await client.get("/metrics")
            assert r_outage.status_code == 200
            out_samples = _parse_prometheus(r_outage.text)
            assert ({"source": "redis_queue"}, 0.0) in out_samples["ya_metrica_metrics_source_up"]
            assert ({"source": "api_memory"}, 1.0) in out_samples["ya_metrica_metrics_source_up"]
            assert ({"state": "unknown"}, 1.0) in out_samples["ya_metrica_worker_progress_state"]
            assert "ya_metrica_queue_depth" not in out_samples
    finally:
        sync_client.delete(keys.progress, keys.consumer, keys.oom, *prefixed_queues)
        sync_client.close()
