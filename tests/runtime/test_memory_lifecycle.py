"""Self-tests for memory_profile harness and deterministic API memory lifecycle guarantees."""

from __future__ import annotations

import asyncio
import gc
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4
from weakref import ref

import pytest
from dependency_injector import providers

from clients.nats.client import NatsJetstreamClient
from clients.nats.consumers.parse_run import ParseRunConsumer
from containers.application import services_container
from settings import NatsSettings
from tests.runtime import memory_profile as mp
from workers import maintenance_runtime


@pytest.fixture(autouse=True)
def diagnostic_redis_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_PASSWORD", "memory-lifecycle-unit-only")


async def test_delivery_entrypoint_does_not_retain_graphs(monkeypatch: pytest.MonkeyPatch) -> None:
    from containers import application

    @asynccontextmanager
    async def session_scope():
        yield MagicMock()

    monkeypatch.setattr(application, "worker_session", session_scope)
    monkeypatch.setattr(application, "ParseRunHandler", lambda **_: AsyncMock())
    gc.collect()
    before = mp.collect_dependency_override_counts()
    for _ in range(20):
        await application.DeliveryParseRunHandler().handle(payload=b"", headers=None, subject="diagnostic")
    gc.collect()
    assert mp.collect_dependency_override_counts() == before


@pytest.mark.parametrize(
    "entrypoint", ["account", "dispatch", "cleanup", "merge", "maintenance", "replay", "delivery"]
)
@pytest.mark.parametrize("outcome", ["success", "error", "cancel"])
async def test_all_entrypoints_release_graphs(entrypoint, outcome, monkeypatch) -> None:
    from containers import application
    from core.services.parse_task_runner import RunOutcome
    from workers.tasks import metrica_maintenance, metrica_parse

    tracked = []
    factory = application.create_parse_services
    failure = {"success": None, "error": RuntimeError("diagnostic"), "cancel": asyncio.CancelledError()}[outcome]
    operation = AsyncMock(side_effect=failure, return_value=RunOutcome())
    collector = AsyncMock(side_effect=failure, return_value=[])
    service = SimpleNamespace(
        run_next_for_account=operation,
        collect_ready_accounts=collector,
        tick=operation,
        dispatch_ready=operation,
        replay_ready=operation,
    )

    @asynccontextmanager
    async def session_scope():
        session = MagicMock()
        tracked.append(ref(session))
        yield session

    def graph_factory(session):
        graph = factory(session)
        tracked.append(ref(graph))
        for name in (
            "task_runner",
            "parse_dispatch_service",
            "cleanup_worker_service",
            "merge_worker_service",
            "maintenance_dispatch_service",
            "parse_intent_replay_service",
            "parse_enqueue_service",
        ):
            getattr(graph, name).override(providers.Object(service))
        return graph

    for module in (application, metrica_parse, metrica_maintenance):
        monkeypatch.setattr(module, "worker_session", session_scope)
        monkeypatch.setattr(module, "create_parse_services", graph_factory)
    monkeypatch.setattr(application, "ParseRunHandler", lambda **_: SimpleNamespace(handle=operation))
    monkeypatch.setattr(metrica_maintenance.settings, "maintenance_runtime_enabled", True)
    lease = MagicMock()
    lease.load_cursor = AsyncMock(return_value=(None, None))
    lease.save_cursor = AsyncMock()
    account = uuid4()

    async def invoke():
        match entrypoint:
            case "account":
                await metrica_parse._process_account(account, "diagnostic")
            case "dispatch":
                await metrica_parse._dispatch_ready(lease)
            case "cleanup" | "merge":
                await metrica_maintenance._tick(account, merge=entrypoint == "merge")
            case "maintenance":
                await metrica_maintenance._dispatch_maintenance(lease)
            case "replay":
                await metrica_maintenance._replay_intents(lease)
            case "delivery":
                await application.DeliveryParseRunHandler().handle(payload=b"", headers=None, subject="diagnostic")

    gc.collect()
    before = mp.collect_dependency_override_counts()
    for _ in range(12):
        if failure is None:
            await invoke()
        else:
            with pytest.raises(type(failure)):
                await invoke()
            failure.__traceback__ = None
    operation.reset_mock()
    collector.reset_mock()
    gc.collect()
    assert mp.collect_dependency_override_counts() == before
    assert all(reference() is None for reference in tracked)


async def test_overlapping_graph_cleanup_preserves_other_graph_and_persistent_overrides() -> None:
    from containers import application

    first_session, second_session = MagicMock(), MagicMock()
    first_ready, first_closed, second_ready = asyncio.Event(), asyncio.Event(), asyncio.Event()
    marker = MagicMock()
    with application.settings_container.nats_settings.override(marker):
        before = mp.collect_dependency_override_counts()

        async def first():
            with application.service_graph_scope(application.create_parse_services(first_session)) as graph:
                first_ready.set()
                await second_ready.wait()
                assert graph.repositories_container.session() is first_session
            first_closed.set()

        async def second():
            await first_ready.wait()
            with application.service_graph_scope(application.create_parse_services(second_session)) as graph:
                second_ready.set()
                await first_closed.wait()
                assert graph.repositories_container.session() is second_session
                assert graph.settings_container.nats_settings() is marker
                assert application.services_container.settings_container.nats_settings() is marker
                assert graph.task_runner()._transaction is second_session

        await asyncio.wait_for(asyncio.gather(first(), second()), timeout=2)
        gc.collect()
        assert mp.collect_dependency_override_counts() == before
        assert application.settings_container.nats_settings() is marker


@pytest.mark.parametrize(
    "raw",
    [
        "nats://secret:password@127.0.0.1:4222",
        "nats://external.invalid:4222",
        "nats://127.0.0.1:4223",
        "nats://127.0.0.1:4222/path",
        "http://127.0.0.1:4222",
        "not-a-url-secret",
    ],
)
def test_local_nats_url_refuses_remote_credentials_and_malformed_targets(raw: str) -> None:
    with pytest.raises(ValueError) as exc_info:
        mp.local_nats_url(raw)
    assert "secret" not in str(exc_info.value)
    assert "password" not in str(exc_info.value)
    assert "nats://" not in str(exc_info.value)


def test_local_nats_url_maps_service_alias_to_loopback() -> None:
    assert mp.local_nats_url("nats://eqsitecms-nats:4222") == "nats://127.0.0.1:4222"


def test_canonical_mode_rejects_shortened_budgets_and_short_mode_is_explicitly_marked(tmp_path: Path) -> None:
    parser = mp.build_parser()
    # Canonical mode with shortened duration must fail closed with ValueError / exit 2
    bad_args = parser.parse_args(
        [
            "--mode",
            "canonical_mm01",
            "--warmup-seconds",
            "10",
            "--measurement-seconds",
            "60",
            "--output",
            str(tmp_path / "out.json"),
        ]
    )
    with pytest.raises(ValueError, match="canonical_mm01 requires"):
        mp.resolve_config(bad_args)

    # Canonical mode with higher memory limit must fail closed (no limit increase allowed)
    limit_args = parser.parse_args(
        [
            "--mode",
            "canonical_mm01",
            "--memory-limit-mib",
            "1024",
            "--output",
            str(tmp_path / "out.json"),
        ]
    )
    with pytest.raises(ValueError, match="canonical_mm01 requires"):
        mp.resolve_config(limit_args)

    # CLI exit code is non-zero (2) for invalid canonical arguments
    exit_code = mp.main_cli(
        [
            "--mode",
            "canonical_mm01",
            "--warmup-seconds",
            "5",
            "--output",
            str(tmp_path / "out.json"),
        ]
    )
    assert exit_code == 2

    # Short diagnostic mode explicitly resolves non-canonical defaults
    short_args = parser.parse_args(["--mode", "short_diagnostic", "--output", str(tmp_path / "short.json")])
    short_cfg = mp.resolve_config(short_args)
    assert short_cfg.mode == "short_diagnostic"
    assert short_cfg.memory_limit_mib == 512
    assert short_cfg.max_tracemalloc_delta_kib == 512.0


def test_assert_no_secrets_in_payload_blocks_credentials_and_allows_aggregates() -> None:
    mp.assert_no_secrets_in_payload(
        {
            "status": "passed",
            "rss": {"net_mib": 0.4},
            "tracemalloc_top_diffs": [
                {"file": "src/workers/maintenance_runtime.py", "lineno": 20, "size_diff_kib": 1.2}
            ],
        }
    )
    for bad in (
        {"url": "postgresql+asyncpg://user:pass1234@127.0.0.1:5439/db"},
        {"header": "Bearer supersecrettoken12345"},
        {"cfg": "password=my_secret_value"},
    ):
        with pytest.raises(ValueError, match="secret-like pattern"):
            mp.assert_no_secrets_in_payload(bad)


def test_read_cgroup_memory_computes_working_set_separately_from_rss(tmp_path: Path) -> None:
    (tmp_path / "memory.current").write_text(str(200 * mp.MIB), encoding="utf-8")
    (tmp_path / "memory.stat").write_text(f"anon {150 * mp.MIB}\ninactive_file {40 * mp.MIB}\n", encoding="utf-8")
    (tmp_path / "memory.max").write_text(str(512 * mp.MIB), encoding="utf-8")
    (tmp_path / "memory.peak").write_text(str(220 * mp.MIB), encoding="utf-8")
    (tmp_path / "memory.events").write_text("low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n", encoding="utf-8")

    cg = mp.read_cgroup_memory(tmp_path)
    assert cg["available"] is True
    assert cg["limit_bytes"] == 512 * mp.MIB
    assert cg["current_mib"] == pytest.approx(200.0)
    assert cg["inactive_file_mib"] == pytest.approx(40.0)
    assert cg["working_set_mib"] == pytest.approx(160.0)
    assert cg["peak_mib"] == pytest.approx(220.0)
    assert cg["oom"] == 0
    assert cg["oom_kill"] == 0


def test_ols_slope_and_mm01_budget_evaluation() -> None:
    assert mp.compute_ols_slope_mib_per_hour([(0.0, 100.0), (1800.0, 101.0), (3600.0, 102.0)]) == pytest.approx(2.0)
    assert mp.compute_ols_slope_mib_per_hour([(0.0, 100.0), (3600.0, 100.0)]) == pytest.approx(0.0)

    cfg = mp.ProfileConfig(
        mode="canonical_mm01",
        profile="both",
        seed=1,
        memory_limit_mib=512,
        warmup_seconds=1800,
        measurement_seconds=7200,
        sample_interval_seconds=30,
        slope_window_seconds=3600,
        cycles_per_sample=1,
        relay_ticks_per_cycle=1,
        nats_reconnect_cycles=1,
        http_health_requests_per_cycle=1,
        nats_fetch_timeout_seconds=0.2,
        max_net_rss_mib=16.0,
        max_ols_slope_mib_per_hour=1.0,
        max_peak_rss_mib=410.0,
        max_peak_working_set_mib=410.0,
        max_override_growth=0,
        max_container_growth=0,
        max_task_growth=0,
        max_tracemalloc_delta_kib=None,
        cgroup_wrapper="require",
        nats_url="nats://127.0.0.1:4222",
    )

    def mk_sample(
        elapsed: float,
        rss: float,
        ws: float,
        *,
        oom_kill: int = 0,
        containers: int = 4,
    ) -> mp.MemorySample:
        return mp.MemorySample(
            elapsed_seconds=elapsed,
            rss_mib=rss,
            vmhwm_mib=rss,
            cgroup_current_mib=ws + 5.0,
            cgroup_working_set_mib=ws,
            cgroup_peak_mib=ws + 5.0,
            cgroup_oom=0,
            cgroup_oom_kill=oom_kill,
            tracemalloc_current_kib=100.0,
            tracemalloc_peak_kib=200.0,
            asyncio_tasks=5,
            open_fds=12,
            scheduled_callbacks=1,
            live_clients={"nats_jetstream_clients": 2, "nats_sdk_connections": 1, "dynamic_containers": containers},
            override_counts={"celery_app_provider": 1},
        )

    ok_eval = mp.evaluate_profile_metrics(
        config=cfg,
        samples=[mk_sample(0.0, 110.0, 90.0), mk_sample(3600.0, 110.5, 90.4), mk_sample(7200.0, 111.0, 90.8)],
        start_overrides={"celery_app_provider": 1},
        end_overrides={"celery_app_provider": 1},
        start_tasks=5,
        end_tasks=5,
        tracemalloc_delta_kib=12.0,
    )
    assert ok_eval["status"] == "passed"
    assert ok_eval["violations"] == []
    assert ok_eval["rss"]["net_mib"] == pytest.approx(1.0)
    assert ok_eval["rss"]["ols_slope_mib_per_hour"] == pytest.approx(0.5)
    assert ok_eval["cgroup_working_set"]["peak_mib"] == pytest.approx(90.8)

    bad_eval = mp.evaluate_profile_metrics(
        config=cfg,
        samples=[
            mk_sample(0.0, 110.0, 90.0),
            mk_sample(3600.0, 120.0, 100.0),
            mk_sample(7200.0, 130.0, 415.0, oom_kill=1, containers=10),
        ],
        start_overrides={"celery_app_provider": 1},
        end_overrides={"celery_app_provider": 8},
        start_tasks=5,
        end_tasks=7,
        tracemalloc_delta_kib=1024.0,
    )
    assert bad_eval["status"] == "failed"
    joined = " | ".join(bad_eval["violations"])
    assert "net_rss_mib" in joined
    assert "ols_slope_mib_per_hour" in joined
    assert "peak_cgroup_working_set_mib" in joined
    assert "cgroup_oom_detected" in joined
    assert "dependency_injector_override_growth" in joined
    assert "dynamic_container_growth" in joined
    assert "asyncio_task_growth" in joined


async def test_run_harness_returns_blocked_when_512mib_cgroup_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mp, "resolve_cgroup_v2_dir", lambda: None)
    cfg = mp.resolve_config(
        mp.build_parser().parse_args(
            ["--mode", "canonical_mm01", "--cgroup-wrapper", "require", "--output", "unused.json"]
        )
    )
    report = await mp.run_harness(cfg)
    assert report["status"] == "blocked"
    assert report["canonical_mm01_compliant"] is False


async def test_relay_results_detaches_di_overrides_and_retains_no_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    class TrackedSession(mp.DiagnosticEmptyOutboxSession):
        pass

    class TrackedPublisher(mp.DiagnosticPublisher):
        pass

    @asynccontextmanager
    async def session_scope():
        yield TrackedSession()

    ticks = 0
    real_sleep = asyncio.sleep

    async def bounded_sleep(_: float) -> None:
        nonlocal ticks
        ticks += 1
        if ticks >= 50:
            raise asyncio.CancelledError()
        await real_sleep(0)

    monkeypatch.setattr(maintenance_runtime, "worker_session", session_scope)
    monkeypatch.setattr(maintenance_runtime.asyncio, "sleep", bounded_sleep)

    gc.collect()
    overrides_before = mp.collect_dependency_override_counts()
    containers_before = mp.collect_live_client_counts()["dynamic_containers"]

    publisher = TrackedPublisher()
    with pytest.raises(asyncio.CancelledError):
        await maintenance_runtime.relay_results(publisher, interval=1)  # type: ignore[arg-type]

    del publisher
    gc.collect()

    overrides_after = mp.collect_dependency_override_counts()
    containers_after = mp.collect_live_client_counts()["dynamic_containers"]
    live_sessions = sum(1 for obj in gc.get_objects() if type(obj) is TrackedSession)
    live_publishers = sum(1 for obj in gc.get_objects() if type(obj) is TrackedPublisher)

    assert ticks == 50
    assert overrides_after == overrides_before
    assert containers_after == containers_before
    assert live_sessions == 0
    assert live_publishers == 0
    # Process-global services container remains intact after transient detaches
    assert services_container.yandex_metrica_service() is not None


async def test_relay_results_detaches_di_overrides_on_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    class FailingSession:
        def begin(self):
            raise RuntimeError("transient db error")

    @asynccontextmanager
    async def session_scope():
        yield FailingSession()

    monkeypatch.setattr(maintenance_runtime, "worker_session", session_scope)

    gc.collect()
    overrides_before = mp.collect_dependency_override_counts()

    with pytest.raises(RuntimeError, match="transient db error"):
        await maintenance_runtime.relay_results(mp.DiagnosticPublisher(), interval=1)  # type: ignore[arg-type]

    gc.collect()
    assert mp.collect_dependency_override_counts() == overrides_before
    assert sum(1 for obj in gc.get_objects() if type(obj) is FailingSession) == 0


async def test_parse_consumer_restart_after_failure_unsubscribes_prior_subscription() -> None:
    cfg: dict[str, Any] = {"_env_file": None, "NATS_CONSUMER_FETCH_TIMEOUT_SECONDS": 0.05}
    settings = NatsSettings(**cfg)
    client = MagicMock()
    sub1, sub2 = AsyncMock(), AsyncMock()
    sub1.fetch.side_effect = RuntimeError("broken-fetch")

    started_second = asyncio.Event()

    async def wait_forever(**_: object):
        started_second.set()
        await asyncio.Event().wait()

    sub2.fetch.side_effect = wait_forever
    client.jetstream.pull_subscribe = AsyncMock(side_effect=[sub1, sub2])

    consumer = ParseRunConsumer(client=client, settings=settings, handler=AsyncMock())
    await consumer.start()
    with pytest.raises(RuntimeError, match="broken-fetch"):
        await consumer.wait()
    assert not consumer.is_running

    # Calling start() without an explicit stop() must clean up sub1 before creating sub2
    await consumer.start()
    await asyncio.wait_for(started_second.wait(), timeout=2)
    sub1.unsubscribe.assert_awaited_once()

    await consumer.stop()
    sub2.unsubscribe.assert_awaited_once()
    assert not consumer.is_running


async def test_nats_client_reconnect_closes_non_connected_prior_connection() -> None:
    cfg: dict[str, Any] = {"_env_file": None}
    client = NatsJetstreamClient(settings=NatsSettings(**cfg))
    stale_conn = MagicMock(is_connected=False, is_closed=False)
    stale_conn.drain = AsyncMock(side_effect=OSError("socket reset"))
    stale_conn.close = AsyncMock()
    fresh_conn = MagicMock(is_connected=True, is_closed=False)
    fresh_conn.connect = AsyncMock()
    fresh_conn.drain = AsyncMock()
    fresh_conn.close = AsyncMock()

    client._connection = stale_conn
    with pytest.MonkeyPatch.context() as mp_ctx:
        mp_ctx.setattr("clients.nats.client.NATS", lambda: fresh_conn)
        await client.connect()

    stale_conn.close.assert_awaited_once()
    fresh_conn.connect.assert_awaited_once()
    assert client.is_connected

    await client.close()
    fresh_conn.close.assert_awaited_once()
    assert not client.is_connected


async def test_supervise_maintenance_repeated_restarts_leave_no_leaked_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = AsyncMock()
    consumer = AsyncMock()
    cycles = 0
    reached_sixth = asyncio.Event()
    real_sleep = asyncio.sleep

    async def wait() -> None:
        nonlocal cycles
        cycles += 1
        if cycles <= 5:
            raise RuntimeError("simulated disconnect")
        reached_sixth.set()
        await asyncio.Event().wait()

    async def relay() -> None:
        await asyncio.Event().wait()

    async def fast_sleep(_: float) -> None:
        await real_sleep(0)

    consumer.wait.side_effect = wait
    monkeypatch.setattr(maintenance_runtime.asyncio, "sleep", fast_sleep)

    tasks_before = len(asyncio.all_tasks())
    sup = asyncio.create_task(maintenance_runtime.supervise_maintenance(client, [consumer], relay))
    await asyncio.wait_for(reached_sixth.wait(), timeout=2)
    assert cycles == 6

    sup.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sup
    await real_sleep(0)

    assert len(asyncio.all_tasks()) == tasks_before
    assert consumer.stop.await_count == client.close.await_count == cycles
