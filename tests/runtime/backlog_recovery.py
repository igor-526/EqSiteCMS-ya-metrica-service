"""Finite RT-BQ probes (BQ-01..03); never consume the canonical queues."""

import argparse
import asyncio
import hashlib
import importlib.metadata
import json
import multiprocessing
import os
import re
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from threading import Barrier, Lock
from uuid import UUID, uuid4

from celery.beat import ScheduleEntry, Scheduler  # type: ignore[import-untyped]
from dotenv import dotenv_values
from kombu import Queue  # type: ignore[import-untyped]
from redis import Redis
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

SERVICE_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SERVICE_ROOT / "src"))
sys.path.insert(0, str(SERVICE_ROOT))

import models  # noqa: E402, F401
from core.entities import DateMode, ParseKind, ParseRun, ParseTask, TaskStatus  # noqa: E402
from core.entities.metrica_maintenance import BindingLifecycle, PendingParseIntent, WorkKind  # noqa: E402
from core.schemas.clients.yandex_service import BindingAccount, MetricaBinding, MetricaCounterBinding  # noqa: E402
from core.services.maintenance_dispatch_service import MaintenanceDispatchService  # noqa: E402
from core.services.parse_dispatch_service import DispatchCursor, ParseDispatchService  # noqa: E402
from models import (  # noqa: E402
    metrica_maintenance_operations,
    metrica_parse_runs,
    metrica_parse_tasks,
    metrica_pending_parse_intents,
)
from repositories.metrica_maintenance_dispatch_repository import MaintenanceDispatchRepository  # noqa: E402
from repositories.metrica_maintenance_storage_repository import MaintenanceStorageRepository  # noqa: E402
from repositories.metrica_parse_run_repository import ParseRunRepository  # noqa: E402
from repositories.metrica_parse_task_repository import ParseTaskRepository  # noqa: E402
from repositories.metrica_pending_parse_repository import PendingParseIntentRepository  # noqa: E402
from settings import CelerySettings  # noqa: E402
from tests.integration.conftest import app_pg_context, drop_owned_schema  # noqa: E402
from tests.runtime.diagnostic_task import validate_namespace  # noqa: E402
from tests.runtime.redis_recovery import local_redis_url  # noqa: E402
from utils.basemodel import metadata  # noqa: E402
from workers.app_factory import create_celery_app  # noqa: E402
from workers.dispatch_guard import (  # noqa: E402
    DispatchGuard,
    DispatchLease,
    DispatchOwnershipLost,
    periodic_dispatch_guard,
    run_periodic_dispatch,
)

OWNED_SCHEMA_PATTERN = re.compile(r"^eqsite_runtime_[0-9a-f]{32}$")
DIAGNOSTIC_DATE = date(2026, 12, 9)


def validate_owned_schema(schema: str) -> str:
    if not OWNED_SCHEMA_PATTERN.fullmatch(schema):
        raise ValueError("blocked: not an owned diagnostic schema")
    return schema


def make_binding(
    tenant: UUID,
    account: UUID,
    *,
    counter_id: str = "1001",
    binding_generation: int = 1,
    cleanup_requested_seq: int = 0,
    cleanup_completed_seq: int = 0,
) -> MetricaBinding:
    return MetricaBinding(
        counter=MetricaCounterBinding(
            counter_id=counter_id,
            equestrian_id=tenant,
            yandex_account=BindingAccount(id=account),
        ),
        binding_generation=binding_generation,
        cleanup_requested_seq=cleanup_requested_seq,
        cleanup_completed_seq=cleanup_completed_seq,
    )


class StaticYandexClient:
    """Deterministic local-only binding map; zero HTTP or provider calls."""

    def __init__(self, bindings: dict[UUID, MetricaBinding]) -> None:
        self._bindings = bindings

    async def get_metrica_binding(self, *, equestrian_id: UUID) -> MetricaBinding:
        return self._bindings[equestrian_id]

    async def get_enc_access_token(self, *, account_id: UUID):
        raise AssertionError("diagnostic harness never requests provider tokens")


class RecordingMaintenanceDispatcher:
    def __init__(self) -> None:
        self.dispatched: list[tuple[UUID, WorkKind]] = []

    async def dispatch_maintenance(self, tenant: UUID, *, kind: WorkKind) -> None:
        self.dispatched.append((tenant, kind))


def local_celery_settings(settings: CelerySettings) -> tuple[CelerySettings, dict]:
    values = settings.model_dump(by_alias=True)
    values["CELERY_APP_BROKER"] = local_redis_url(settings.celery_app_broker, 5)
    values["CELERY_APP_BACKEND"] = local_redis_url(settings.celery_app_backend, 6)
    return CelerySettings(**{"_env_file": None, **values}), values


def cleanup_probe_keys(settings: CelerySettings, namespace: str) -> dict[str, int]:
    validate_namespace(namespace)
    counts = {}
    for database, url in ((5, settings.celery_app_broker), (6, settings.celery_app_backend)):
        with Redis.from_url(local_redis_url(url, database), socket_timeout=3, socket_connect_timeout=3) as client:
            keys = []
            for key in client.scan_iter(match=namespace + "*", count=100):
                keys.append(key)
                if len(keys) > 100:
                    raise RuntimeError("probe cleanup exceeds bound")
            if keys:
                client.delete(*keys)
            counts[str(database)] = len(keys)
    return counts


def residual_probe_keys(settings: CelerySettings, namespace: str) -> dict[str, int]:
    validate_namespace(namespace)
    counts = {}
    for database, url in ((5, settings.celery_app_broker), (6, settings.celery_app_backend)):
        with Redis.from_url(local_redis_url(url, database), socket_timeout=3, socket_connect_timeout=3) as client:
            counts[str(database)] = sum(1 for _ in client.scan_iter(match=namespace + "*", count=100))
    return counts


@asynccontextmanager
async def owned_pg_schema() -> AsyncIterator[tuple[AsyncEngine, dict, dict]]:
    """Create and drop an owned diagnostic schema in the existing local app PostgreSQL."""
    context = app_pg_context()
    schema = validate_owned_schema(context["resource"]["schema"])
    admin_engine = create_async_engine(
        context["url"], poolclass=NullPool, connect_args={"command_timeout": 5}, hide_parameters=True
    )
    schema_engine = create_async_engine(
        context["url"], poolclass=NullPool, connect_args=context["connect_args"], hide_parameters=True
    )
    audit: dict = {
        "pgIdentity": {**context["identity"], "schema": schema},
        "pgSchemaDropped": False,
    }
    try:
        async with asyncio.timeout(10), admin_engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        async with asyncio.timeout(10), schema_engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        yield schema_engine, context, audit
    finally:
        await schema_engine.dispose()
        try:
            async with asyncio.timeout(10), admin_engine.begin() as conn:
                await drop_owned_schema(conn, schema)
            async with asyncio.timeout(10), admin_engine.connect() as conn:
                remaining = await conn.scalar(
                    text("SELECT schema_name FROM information_schema.schemata WHERE schema_name = :schema"),
                    {"schema": schema},
                )
            audit["pgSchemaDropped"] = remaining is None
        finally:
            await admin_engine.dispose()


async def _seed_parse_task(
    session: AsyncSession,
    *,
    tenant: UUID,
    account: UUID,
    counter_id: str,
    next_attempt_at: datetime,
    status: TaskStatus = TaskStatus.QUEUED,
    binding_generation: int = 1,
    cleanup_seq: int = 0,
) -> tuple[UUID, UUID]:
    run_repo = ParseRunRepository(session)
    run_id, task_id = uuid4(), uuid4()
    run = ParseRun(
        id=run_id,
        job_id=uuid4(),
        equestrian_id=tenant,
        binding_generation=binding_generation,
        observed_cleanup_requested_seq=cleanup_seq,
        date_mode=DateMode.EXPLICIT,
    )
    task = ParseTask(
        id=task_id,
        run_id=run_id,
        equestrian_id=tenant,
        binding_generation=binding_generation,
        observed_cleanup_requested_seq=cleanup_seq,
        counter_id=counter_id,
        yandex_account_id=account,
        kind=ParseKind.PAGES,
        date_from=DIAGNOSTIC_DATE,
        date_to=DIAGNOSTIC_DATE,
        sequence=0,
        status=TaskStatus.QUEUED,
        max_attempts=3,
        next_attempt_at=next_attempt_at,
    )
    created = await run_repo.create_run_with_tasks(run, [task])
    assert created
    if status != TaskStatus.QUEUED:
        await session.execute(
            metrica_parse_tasks.update()
            .where(metrica_parse_tasks.c.id == task_id)
            .values(status=status, finished_at=func.clock_timestamp())
        )
    return run_id, task_id


def probe_app(settings: CelerySettings, namespace: str, *, queue_name: str = "backlog_probe"):
    validate_namespace(namespace)
    app = create_celery_app(settings, 30, task_packages=())
    for name in tuple(app.tasks):
        if not name.startswith("celery."):
            app.tasks.pop(name)
    app.conf.update(
        task_queues=(Queue(queue_name),),
        task_default_queue=queue_name,
        task_routes={},
        worker_enable_remote_control=False,
        broker_transport_options={**app.conf.broker_transport_options, "global_keyprefix": namespace},
        result_backend_transport_options={**app.conf.result_backend_transport_options, "global_keyprefix": namespace},
    )

    def record(token: str):
        if len(token) != 32 or any(character not in "0123456789abcdef" for character in token):
            raise ValueError("invalid probe token")
        with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
            client.set(f"{namespace}receipt:{token}", "executed", ex=120)

    for entry in app.conf.beat_schedule.values():
        app.task(name=entry["task"], shared=False, lazy=False, ignore_result=True)(record)
    return app


def worker_main(values: dict, namespace: str):
    with open(os.devnull, "w") as sink:
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
        app = probe_app(CelerySettings(**{"_env_file": None, **values}), namespace)
        try:
            app.worker_main(
                [
                    "worker",
                    "--pool=solo",
                    "--concurrency=1",
                    "-Q",
                    "backlog_probe",
                    "--loglevel=ERROR",
                    "--without-heartbeat",
                    "--without-gossip",
                    "--without-mingle",
                ]
            )
        finally:
            app.close()


async def _bq01_pg_rediscovery() -> dict:
    """Verify expired Redis signals do not delete durable PG work and next cycle rediscovers it."""
    tenant, account = uuid4(), uuid4()
    intent_tenant = uuid4()
    cleanup_tenant, cleanup_op = uuid4(), uuid4()
    bindings = {tenant: make_binding(tenant, account, counter_id="1001")}
    now = datetime.now(UTC)

    async with owned_pg_schema() as (engine, _ctx, audit):
        async with AsyncSession(engine) as seed_session:
            async with seed_session.begin():
                await _seed_parse_task(
                    seed_session,
                    tenant=tenant,
                    account=account,
                    counter_id="1001",
                    next_attempt_at=now - timedelta(seconds=10),
                )
                await PendingParseIntentRepository(seed_session).enqueue_intent(
                    PendingParseIntent(uuid4(), intent_tenant, "auto"),
                    lifecycle=BindingLifecycle(1, 0, 0, account_id=uuid4(), counter_id="2001"),
                )
                await MaintenanceStorageRepository(seed_session).save_operation(
                    cleanup_tenant, cleanup_op, kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1
                )

        # Independent readback session simulating a fresh periodic cycle after expired Redis signals dropped.
        async with AsyncSession(engine) as read_session:
            parse_service = ParseDispatchService(
                task_repository=ParseTaskRepository(read_session),
                transaction=read_session,
                yandex_client=StaticYandexClient(bindings),
            )
            rediscovered_accounts = await parse_service.collect_ready_accounts(limit=10)
            async with read_session.begin():
                rediscovered_intents = await PendingParseIntentRepository(read_session).ready_intents(limit=10)
                rediscovered_cleanup = await MaintenanceDispatchRepository(read_session).ready_tenants(
                    kind=WorkKind.CLEANUP, limit=10
                )
                raw_ready = await read_session.scalar(
                    select(func.count())
                    .select_from(metrica_parse_tasks)
                    .where(metrica_parse_tasks.c.status == TaskStatus.QUEUED)
                )
                ready_tasks_count = int(raw_ready) if raw_ready else 0

    passed = all(
        (
            rediscovered_accounts == [account],
            len(rediscovered_intents) == 1,
            rediscovered_cleanup == [cleanup_tenant],
            ready_tasks_count == 1,
            audit["pgSchemaDropped"],
        )
    )
    return {
        "pgIdentity": audit["pgIdentity"],
        "readyParseTasksPreserved": ready_tasks_count,
        "rediscoveredAccounts": len(rediscovered_accounts),
        "rediscoveredIntents": len(rediscovered_intents),
        "rediscoveredCleanupTenants": len(rediscovered_cleanup),
        "pgSchemaDropped": audit["pgSchemaDropped"],
        "status": "passed" if passed else "failed",
    }


def freshness(settings: CelerySettings, *, expect_expiry: bool) -> dict:
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    settings, values = local_celery_settings(settings)
    app = probe_app(settings, namespace)
    worker = None
    result: dict = {"scenarioId": "BQ-01", "route": namespace + "backlog_probe", "domLocator": None}
    try:
        non_periodic_short_expiry = any(
            entry["task"] in {"metrica.process_account", "metrica.cleanup_tick", "metrica.merge_tick"}
            for entry in app.conf.beat_schedule.values()
        )
        with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
            client.ping()
            scheduler = Scheduler(app=app, lazy=True)
            fresh_tokens, expired_tokens = [], []
            now = datetime.now(UTC)
            for name, config in app.conf.beat_schedule.items():
                token = uuid4().hex
                fresh_tokens.append(token)
                scheduler.apply_async(ScheduleEntry(name=name, app=app, args=[token], **config), advance=False)
            messages = [json.loads(raw) for raw in client.lrange(namespace + "backlog_probe", 0, 2)]
            wire = [{"task": item["headers"]["task"], "expires": item["headers"].get("expires")} for item in messages]
            has_expiry = len(wire) == 3 and all(
                item["expires"] and 0 < (datetime.fromisoformat(item["expires"]) - now).total_seconds() <= 65
                for item in wire
            )
            for name, config in app.conf.beat_schedule.items():
                token = uuid4().hex
                expired_tokens.append(token)
                expired_config = {**config, "options": {"expires": now - timedelta(seconds=5)}}
                scheduler.apply_async(ScheduleEntry(name=name, app=app, args=[token], **expired_config), advance=False)
            sentinel = uuid4().hex
            app.send_task(next(iter(app.conf.beat_schedule.values()))["task"], args=[sentinel])
            worker = multiprocessing.get_context("spawn").Process(target=worker_main, args=(values, namespace))
            worker.start()
            deadline = time.monotonic() + 30
            while not client.exists(f"{namespace}receipt:{sentinel}") and time.monotonic() < deadline:
                time.sleep(0.1)
            fresh = sum(bool(client.exists(f"{namespace}receipt:{token}")) for token in fresh_tokens)
            expired = sum(bool(client.exists(f"{namespace}receipt:{token}")) for token in expired_tokens)
            pg_rediscovery = asyncio.run(_bq01_pg_rediscovery())
            passed = all(
                (
                    has_expiry == expect_expiry,
                    not non_periodic_short_expiry,
                    fresh == 3,
                    expired == 0,
                    bool(client.exists(f"{namespace}receipt:{sentinel}")),
                    pg_rediscovery["status"] == "passed",
                )
            )
            result.update(
                wire=wire,
                hasExpiry=bool(has_expiry),
                nonPeriodicShortExpiry=non_periodic_short_expiry,
                freshExecuted=fresh,
                expiredExecuted=expired,
                sentinelExecuted=bool(client.exists(f"{namespace}receipt:{sentinel}")),
                pgRediscovery=pg_rediscovery,
                status="passed" if passed else "failed",
            )
    finally:
        if worker is not None and worker.pid:
            worker.terminate()
            worker.join(5)
            if worker.is_alive():
                worker.kill()
                worker.join(5)
            result["workerStopped"] = not worker.is_alive()
        app.close()
        result["cleanedKeys"] = cleanup_probe_keys(settings, namespace)
        result["residualKeys"] = residual_probe_keys(settings, namespace)
        if result["residualKeys"] != {"5": 0, "6": 0}:
            result["status"] = "failed"
    return result


def abandoned_owner(url: str, key: str, ready_key: str) -> None:
    with Redis.from_url(url, socket_timeout=3, socket_connect_timeout=3) as client:
        with DispatchGuard(client, key, ttl_seconds=2).hold() as acquired:
            if acquired:
                client.set(ready_key, "ready", ex=10)
                time.sleep(10)


async def _bq02_long_pass_and_pg(settings: CelerySettings, namespace: str) -> dict:
    """Verify long-pass lease renewal/loss on Redis DB 5 + PG deferred/fencing/claim exclusivity."""
    renewal_key = namespace + "long-pass-renewal"
    loss_key = namespace + "long-pass-loss"
    duplicate_coalesced = False
    long_pass_completed = False
    ownership_loss_stopped = False
    successor_preserved = False

    with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
        guard = DispatchGuard(client, renewal_key, ttl_seconds=0.3)

        async def long_work(lease: DispatchLease) -> None:
            nonlocal duplicate_coalesced, long_pass_completed
            await asyncio.sleep(0.45)
            lease()
            duplicate_coalesced = not await DispatchGuard(client, renewal_key, ttl_seconds=0.3).run(
                lambda _l: asyncio.sleep(0)
            )
            await asyncio.sleep(0.2)
            lease()
            long_pass_completed = True

        ran = await guard.run(long_work)
        assert ran

        loss_guard = DispatchGuard(client, loss_key, ttl_seconds=0.25)

        async def losing_work(lease: DispatchLease) -> None:
            await asyncio.sleep(0.05)
            client.set(loss_key, "successor-token", px=5000)
            await asyncio.sleep(0.25)
            lease()

        try:
            await loss_guard.run(losing_work)
        except DispatchOwnershipLost:
            ownership_loss_stopped = True
        successor_preserved = client.get(loss_key) == b"successor-token"

    # Real PG: deferred retry tenant, ready tenant, cleanup-fenced tenant, completed task, concurrent claims
    deferred_tenant, deferred_account = uuid4(), uuid4()
    ready_tenant, ready_account = uuid4(), uuid4()
    fenced_tenant, fenced_account = uuid4(), uuid4()
    completed_tenant, completed_account = uuid4(), uuid4()
    bindings = {
        deferred_tenant: make_binding(deferred_tenant, deferred_account, counter_id="1001"),
        ready_tenant: make_binding(ready_tenant, ready_account, counter_id="1002"),
        fenced_tenant: make_binding(
            fenced_tenant,
            fenced_account,
            counter_id="1003",
            cleanup_requested_seq=1,
            cleanup_completed_seq=0,
        ),
        completed_tenant: make_binding(completed_tenant, completed_account, counter_id="1004"),
    }
    now = datetime.now(UTC)

    async with owned_pg_schema() as (engine, _ctx, audit):
        async with AsyncSession(engine) as seed_session:
            async with seed_session.begin():
                await _seed_parse_task(
                    seed_session,
                    tenant=deferred_tenant,
                    account=deferred_account,
                    counter_id="1001",
                    next_attempt_at=now + timedelta(seconds=300),
                )
                _, ready_task_id = await _seed_parse_task(
                    seed_session,
                    tenant=ready_tenant,
                    account=ready_account,
                    counter_id="1002",
                    next_attempt_at=now - timedelta(seconds=10),
                )
                await _seed_parse_task(
                    seed_session,
                    tenant=fenced_tenant,
                    account=fenced_account,
                    counter_id="1003",
                    next_attempt_at=now - timedelta(seconds=10),
                )
                await MaintenanceStorageRepository(seed_session).save_operation(
                    fenced_tenant, uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1
                )
                _, completed_task_id = await _seed_parse_task(
                    seed_session,
                    tenant=completed_tenant,
                    account=completed_account,
                    counter_id="1004",
                    next_attempt_at=now - timedelta(seconds=10),
                    status=TaskStatus.SUCCEEDED,
                )

        async with AsyncSession(engine) as disc_session:
            service = ParseDispatchService(
                task_repository=ParseTaskRepository(disc_session),
                transaction=disc_session,
                yandex_client=StaticYandexClient(bindings),
            )
            discovered = await service.collect_ready_accounts(limit=10)

        # Completed task must never be re-claimed
        async with AsyncSession(engine) as completed_session:
            async with completed_session.begin():
                reclaimed_completed = await ParseTaskRepository(completed_session).claim(
                    completed_account,
                    equestrian_id=completed_tenant,
                    lifecycle=bindings[completed_tenant].lifecycle(),
                    locked_by="completed-probe",
                    lease_seconds=60,
                )

        # Two independent sessions racing claim for the same ready account (simulating expired Redis lock)
        start_gate = asyncio.Event()

        async def compete_claim(worker_id: str) -> UUID | None:
            async with AsyncSession(engine) as claim_session:
                await start_gate.wait()
                async with claim_session.begin():
                    claimed = await ParseTaskRepository(claim_session).claim(
                        ready_account,
                        equestrian_id=ready_tenant,
                        lifecycle=bindings[ready_tenant].lifecycle(),
                        locked_by=worker_id,
                        lease_seconds=60,
                    )
                    return claimed.id if claimed is not None else None

        claim_tasks = [asyncio.create_task(compete_claim("worker-a")), asyncio.create_task(compete_claim("worker-b"))]
        await asyncio.sleep(0.05)
        start_gate.set()
        claim_results = await asyncio.gather(*claim_tasks)
        claims_succeeded = sum(item is not None for item in claim_results)

        # Independent persisted readback in a brand new session
        async with AsyncSession(engine) as verify_session:
            ready_status = await verify_session.scalar(
                select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.id == ready_task_id)
            )
            completed_status = await verify_session.scalar(
                select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.id == completed_task_id)
            )
            deferred_status = await verify_session.scalar(
                select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.equestrian_id == deferred_tenant)
            )

    pg_passed = all(
        (
            discovered == [ready_account],
            reclaimed_completed is None,
            claims_succeeded == 1,
            ready_status == TaskStatus.RUNNING,
            completed_status == TaskStatus.SUCCEEDED,
            deferred_status == TaskStatus.QUEUED,
            audit["pgSchemaDropped"],
        )
    )
    return {
        "longPassRenewed": long_pass_completed,
        "longPassDuplicateCoalesced": duplicate_coalesced,
        "ownershipLossStopped": ownership_loss_stopped,
        "successorPreserved": successor_preserved,
        "pgIdentity": audit["pgIdentity"],
        "deferredDidNotBlockReady": discovered == [ready_account],
        "fencedTenantExcluded": fenced_account not in discovered,
        "completedTaskExcluded": completed_account not in discovered and reclaimed_completed is None,
        "concurrentDbClaimsSucceeded": claims_succeeded,
        "readbackStates": {
            "readyTask": str(ready_status),
            "completedTask": str(completed_status),
            "deferredTask": str(deferred_status),
        },
        "pgSchemaDropped": audit["pgSchemaDropped"],
        "status": "passed"
        if all(
            (
                long_pass_completed,
                duplicate_coalesced,
                ownership_loss_stopped,
                successor_preserved,
                pg_passed,
            )
        )
        else "failed",
    }


def coalescing(settings: CelerySettings) -> dict:
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    settings, _values = local_celery_settings(settings)
    app = probe_app(settings, namespace)
    owner = None
    result: dict = {"scenarioId": "BQ-02", "route": namespace, "domLocator": None}
    try:
        barrier, mutex = Barrier(8), Lock()
        active, maximum, passes = 0, 0, 0

        def contender():
            nonlocal active, maximum, passes
            barrier.wait(timeout=10)
            with periodic_dispatch_guard(app, "dispatch_ready") as acquired:
                if not acquired:
                    return
                with mutex:
                    active += 1
                    passes += 1
                    maximum = max(maximum, active)
                time.sleep(0.5)
                with mutex:
                    active -= 1

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(lambda _: contender(), range(8)))
        with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
            release_after_error = False
            try:
                with periodic_dispatch_guard(app, "dispatch_ready") as acquired:
                    assert acquired
                    raise ValueError("diagnostic failure")
            except ValueError:
                with periodic_dispatch_guard(app, "dispatch_ready") as acquired:
                    release_after_error = acquired
            key = namespace + "expired-owner"
            old_context = DispatchGuard(client, key, ttl_seconds=0.1).hold()
            assert old_context.__enter__()
            deadline = time.monotonic() + 3
            while client.exists(key) and time.monotonic() < deadline:
                time.sleep(0.02)
            with DispatchGuard(client, key, ttl_seconds=5).hold() as acquired:
                assert acquired
                successor = client.get(key)
                old_context.__exit__(None, None, None)
                token_safe = successor is not None and client.get(key) == successor
            ready_key = namespace + "owner-ready"
            owner = multiprocessing.get_context("spawn").Process(
                target=abandoned_owner, args=(settings.celery_app_broker, key, ready_key)
            )
            owner.start()
            deadline = time.monotonic() + 10
            while not client.exists(ready_key) and time.monotonic() < deadline:
                time.sleep(0.02)
            assert client.exists(ready_key)
            owner.terminate()
            owner.join(5)
            assert not owner.is_alive()
            deadline = time.monotonic() + 3
            while client.exists(key) and time.monotonic() < deadline:
                time.sleep(0.02)
            with DispatchGuard(client, key).hold() as acquired:
                death_recovered = acquired
        pg_and_long_pass = asyncio.run(_bq02_long_pass_and_pg(settings, namespace))
        passed = all(
            (
                passes == maximum == 1,
                release_after_error,
                token_safe,
                death_recovered,
                pg_and_long_pass["status"] == "passed",
            )
        )
        result.update(
            contenders=8,
            passes=passes,
            maximumActive=maximum,
            releaseAfterError=release_after_error,
            tokenSafeRelease=token_safe,
            deathRecovered=death_recovered,
            longPassAndPg=pg_and_long_pass,
            status="passed" if passed else "failed",
        )
    finally:
        if owner is not None and owner.pid:
            if owner.is_alive():
                owner.kill()
            owner.join(5)
        app.close()
        result["cleanedKeys"] = cleanup_probe_keys(settings, namespace)
        result["residualKeys"] = residual_probe_keys(settings, namespace)
        if result["residualKeys"] != {"5": 0, "6": 0}:
            result["status"] = "failed"
    return result


def _old_signal_probe_app(
    settings: CelerySettings,
    namespace: str,
    schema: str,
    limit: int,
    bindings_spec: list[tuple[str, str, str]],
):
    """Isolated diagnostic Celery app for BQ-03 old-signal recovery (zero provider calls)."""
    validate_namespace(namespace)
    validate_owned_schema(schema)
    queue_name = "old_backlog_probe"
    app = create_celery_app(settings, 30, task_packages=())
    for name in tuple(app.tasks):
        if not name.startswith("celery."):
            app.tasks.pop(name)
    app.conf.update(
        task_queues=(Queue(queue_name),),
        task_default_queue=queue_name,
        task_routes={},
        worker_enable_remote_control=False,
        broker_transport_options={**app.conf.broker_transport_options, "global_keyprefix": namespace},
        result_backend_transport_options={**app.conf.result_backend_transport_options, "global_keyprefix": namespace},
    )

    bindings = {UUID(t): make_binding(UUID(t), UUID(a), counter_id=c) for t, a, c in bindings_spec}
    account_to_tenant = {UUID(a): UUID(t) for t, a, _ in bindings_spec}

    async def execute_guarded_pass(token: str) -> dict:
        pg_ctx = app_pg_context()
        connect_args = {"server_settings": {"search_path": schema}, "command_timeout": 5}
        engine = create_async_engine(
            pg_ctx["url"], poolclass=NullPool, connect_args=connect_args, hide_parameters=True
        )
        pass_info: dict = {"token": token, "dispatched": 0, "completed": [], "duplicateClaims": 0}
        try:

            async def work(lease: DispatchLease) -> None:
                lease()
                recovery_after, queued_after = await lease.load_cursor()
                cursor = DispatchCursor(recovery_after=recovery_after, queued_after=queued_after)
                async with AsyncSession(engine) as session:
                    service = ParseDispatchService(
                        task_repository=ParseTaskRepository(session),
                        transaction=session,
                        yandex_client=StaticYandexClient(bindings),
                    )
                    accounts = await service.collect_ready_accounts(limit=limit, ensure_active=lease, cursor=cursor)
                pass_info["dispatched"] = len(accounts)
                for account_id in accounts:
                    lease()
                    tenant_id = account_to_tenant[account_id]
                    lifecycle = bindings[tenant_id].lifecycle()
                    async with AsyncSession(engine) as work_session:
                        repo = ParseTaskRepository(work_session)
                        async with work_session.begin():
                            claimed = await repo.claim(
                                account_id,
                                equestrian_id=tenant_id,
                                lifecycle=lifecycle,
                                locked_by=f"bq03-{token[:8]}",
                                lease_seconds=60,
                            )
                            if claimed is not None:
                                await repo.mark_succeeded(claimed.id, locked_by=f"bq03-{token[:8]}")
                                pass_info["completed"].append(str(account_id))
                        # Immediately attempt a duplicate claim for the same completed account
                        async with work_session.begin():
                            dup = await repo.claim(
                                account_id,
                                equestrian_id=tenant_id,
                                lifecycle=lifecycle,
                                locked_by=f"bq03-dup-{token[:8]}",
                                lease_seconds=60,
                            )
                            if dup is not None:
                                pass_info["duplicateClaims"] += 1
                await lease.save_cursor(recovery_after=cursor.recovery_after, queued_after=cursor.queued_after)

            await run_periodic_dispatch(app, "dispatch_ready", work)
        finally:
            await engine.dispose()
        return pass_info

    def handle_old_signal(token: str):
        if len(token) != 32 or any(ch not in "0123456789abcdef" for ch in token):
            raise ValueError("invalid probe token")
        info = asyncio.run(execute_guarded_pass(token))
        with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
            client.rpush(f"{namespace}passes", json.dumps(info))
            client.set(f"{namespace}receipt:{token}", "executed", ex=120)

    def handle_sentinel(token: str):
        if len(token) != 32 or any(ch not in "0123456789abcdef" for ch in token):
            raise ValueError("invalid probe token")
        with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
            client.set(f"{namespace}receipt:{token}", "sentinel", ex=120)

    app.task(name="metrica.dispatch_ready", shared=False, lazy=False, ignore_result=True)(handle_old_signal)
    app.task(name="metrica.bq03_sentinel", shared=False, lazy=False, ignore_result=True)(handle_sentinel)
    return app


def _wait_for_receipt(client: Redis, key: str, *, timeout_seconds: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while not client.exists(key) and time.monotonic() < deadline:
        time.sleep(0.1)
    return bool(client.exists(key))


def old_signal_worker_main(namespace: str, schema: str, limit: int, bindings_spec: list[tuple[str, str, str]]) -> None:
    with open(os.devnull, "w") as sink:
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
        raw_values: dict = {"_env_file": None, **dotenv_values(SERVICE_ROOT / ".env")}
        settings, _ = local_celery_settings(CelerySettings(**raw_values))
        app = _old_signal_probe_app(settings, namespace, schema, limit, bindings_spec)
        try:
            app.worker_main(
                [
                    "worker",
                    "--pool=solo",
                    "--concurrency=1",
                    "-Q",
                    "old_backlog_probe",
                    "--loglevel=ERROR",
                    "--without-heartbeat",
                    "--without-gossip",
                    "--without-mingle",
                ]
            )
        finally:
            app.close()


async def _run_bq03_async(settings: CelerySettings) -> dict:
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    settings, _ = local_celery_settings(settings)
    limit = 2
    old_signal_count = 6
    now = datetime.now(UTC)

    # Sort 5 tenant UUIDs for deterministic keyset cursor wraparound observation
    ready_pairs = sorted((uuid4(), uuid4()) for _ in range(5))
    completed_tenant, completed_account = uuid4(), uuid4()
    bindings: dict[UUID, MetricaBinding] = {}
    bindings_spec: list[tuple[str, str, str]] = []
    for idx, (tenant, account) in enumerate(ready_pairs):
        cid = f"500{idx}"
        bindings[tenant] = make_binding(tenant, account, counter_id=cid)
        bindings_spec.append((str(tenant), str(account), cid))
    bindings[completed_tenant] = make_binding(completed_tenant, completed_account, counter_id="5099")
    bindings_spec.append((str(completed_tenant), str(completed_account), "5099"))

    worker = None
    app = None
    result: dict = {
        "scenarioId": "BQ-03",
        "route": namespace + "old_backlog_probe",
        "domLocator": None,
        "productionBacklogClosed": False,
        "scopeNote": (
            "Local diagnostic verification only; production backlog drain is NOT executed "
            "and requires separate operator approval and approved runbook."
        ),
    }

    try:
        async with owned_pg_schema() as (engine, _ctx, audit):
            schema = audit["pgIdentity"]["schema"]

            # Seed durable PG workload
            async with AsyncSession(engine) as seed_session:
                async with seed_session.begin():
                    for idx, (tenant, account) in enumerate(ready_pairs):
                        await _seed_parse_task(
                            seed_session,
                            tenant=tenant,
                            account=account,
                            counter_id=f"500{idx}",
                            next_attempt_at=now - timedelta(seconds=10),
                        )
                    await _seed_parse_task(
                        seed_session,
                        tenant=completed_tenant,
                        account=completed_account,
                        counter_id="5099",
                        next_attempt_at=now - timedelta(seconds=10),
                        status=TaskStatus.SUCCEEDED,
                    )
                    intent_repo = PendingParseIntentRepository(seed_session)
                    for _ in range(2):
                        await intent_repo.enqueue_intent(
                            PendingParseIntent(uuid4(), uuid4(), "auto"),
                            lifecycle=BindingLifecycle(1, 0, 0, account_id=uuid4(), counter_id="6001"),
                        )
                    maint_storage = MaintenanceStorageRepository(seed_session)
                    for _ in range(2):
                        await maint_storage.save_operation(
                            uuid4(), uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1
                        )
                    for _ in range(2):
                        mt, mop = uuid4(), uuid4()
                        await maint_storage.save_operation(mt, mop, kind=WorkKind.MERGE, normalization_revision=1)
                        await maint_storage.seal(mt, mop, part_count=0)

            app = _old_signal_probe_app(settings, namespace, schema, limit, bindings_spec)

            # 1) Discovery-only fairness wraparound across 3 bounded cycles with Redis DB 5 cursor
            fairness_seen: set[UUID] = set()
            fairness_counts: list[int] = []

            async def fairness_cycle(lease: DispatchLease) -> None:
                recovery_after, queued_after = await lease.load_cursor()
                cursor = DispatchCursor(recovery_after=recovery_after, queued_after=queued_after)
                async with AsyncSession(engine) as disc_session:
                    service = ParseDispatchService(
                        task_repository=ParseTaskRepository(disc_session),
                        transaction=disc_session,
                        yandex_client=StaticYandexClient(bindings),
                    )
                    accounts = await service.collect_ready_accounts(limit=limit, ensure_active=lease, cursor=cursor)
                fairness_counts.append(len(accounts))
                fairness_seen.update(accounts)
                await lease.save_cursor(recovery_after=cursor.recovery_after, queued_after=cursor.queued_after)

            for _ in range(3):
                assert await run_periodic_dispatch(app, "dispatch_ready", fairness_cycle)

            # Reset diagnostic cursor before worker drain for deterministic [2, 2, 1, 0, 0, 0] trace
            with Redis.from_url(settings.celery_app_broker, socket_timeout=3, socket_connect_timeout=3) as client:
                client.delete(f"{namespace}metrica:dispatch_guard:dispatch_ready:cursor")

                # 2) Publish 6 old-style dispatcher signals WITHOUT expires on diagnostic route
                old_tokens = []
                for _ in range(old_signal_count):
                    token = uuid4().hex
                    old_tokens.append(token)
                    app.send_task("metrica.dispatch_ready", args=[token], expires=None)
                wire_msgs = [json.loads(raw) for raw in client.lrange(namespace + "old_backlog_probe", 0, 20)]
                null_expiry_count = sum(1 for item in wire_msgs if item["headers"].get("expires") is None)
                sentinel = uuid4().hex
                app.send_task("metrica.bq03_sentinel", args=[sentinel])

                worker = multiprocessing.get_context("spawn").Process(
                    target=old_signal_worker_main, args=(namespace, schema, limit, bindings_spec)
                )
                worker.start()
                sentinel_executed = await asyncio.to_thread(
                    _wait_for_receipt, client, f"{namespace}receipt:{sentinel}", timeout_seconds=30.0
                )
                old_executed = sum(bool(client.exists(f"{namespace}receipt:{t}")) for t in old_tokens)
                pass_records = [json.loads(raw) for raw in client.lrange(f"{namespace}passes", 0, 20)]

            # 3) Bounded maintenance (total budget = 2, cleanup priority) + bounded intent discovery
            async with AsyncSession(engine) as maint_session:
                maint_disp = RecordingMaintenanceDispatcher()
                maint_service = MaintenanceDispatchService(
                    repository=MaintenanceDispatchRepository(maint_session),
                    transaction=maint_session,
                    dispatcher=maint_disp,
                    merge_available=True,
                )
                maint_sent = await maint_service.dispatch_ready(limit=limit)
                async with maint_session.begin():
                    bounded_intents = await PendingParseIntentRepository(maint_session).ready_intents(limit=1)

            # 4) Independent persisted readback in a brand new AsyncSession
            async with AsyncSession(engine) as verify_session:
                runs_persisted = int(
                    await verify_session.scalar(select(func.count()).select_from(metrica_parse_runs)) or 0
                )
                tasks_persisted = int(
                    await verify_session.scalar(select(func.count()).select_from(metrica_parse_tasks)) or 0
                )
                raw_succeeded = await verify_session.scalar(
                    select(func.count())
                    .select_from(metrica_parse_tasks)
                    .where(metrica_parse_tasks.c.status == TaskStatus.SUCCEEDED)
                )
                tasks_succeeded = int(raw_succeeded) if raw_succeeded else 0
                raw_intents = await verify_session.scalar(
                    select(func.count())
                    .select_from(metrica_pending_parse_intents)
                    .where(metrica_pending_parse_intents.c.status == "pending")
                )
                intents_persisted = int(raw_intents) if raw_intents else 0
                maint_ops_persisted = int(
                    await verify_session.scalar(select(func.count()).select_from(metrica_maintenance_operations)) or 0
                )

        per_pass_dispatched = [int(item["dispatched"]) for item in pass_records]
        completed_ids = [account_id for item in pass_records for account_id in item["completed"]]
        duplicate_claims = sum(int(item["duplicateClaims"]) for item in pass_records)
        max_per_pass = max(per_pass_dispatched, default=0)
        unique_completed = len(set(completed_ids))
        duplicate_completions = len(completed_ids) - unique_completed

        passed = all(
            (
                null_expiry_count == old_signal_count,
                sentinel_executed,
                old_executed == old_signal_count,
                max_per_pass <= limit,
                per_pass_dispatched == [2, 2, 1, 0, 0, 0],
                unique_completed == 5,
                duplicate_completions == 0,
                duplicate_claims == 0,
                len(fairness_seen) == 5,
                max(fairness_counts, default=0) <= limit,
                maint_sent == limit,
                [kind for _, kind in maint_disp.dispatched] == [WorkKind.CLEANUP, WorkKind.CLEANUP],
                len(bounded_intents) == 1,
                runs_persisted == 6,
                tasks_persisted == 6,
                tasks_succeeded == 6,
                intents_persisted == 2,
                maint_ops_persisted == 4,
                audit["pgSchemaDropped"],
            )
        )
        result.update(
            configuredLimit=limit,
            pgIdentity=audit["pgIdentity"],
            redisSignalsVsDb={
                "oldSignalsSeeded": old_signal_count,
                "oldSignalsNullExpiry": null_expiry_count,
                "durableReadyParseTasksInitial": 5,
                "durableSucceededParseTasksInitial": 1,
                "durablePendingIntents": intents_persisted,
                "durableMaintenanceOps": maint_ops_persisted,
                "signalsEqualDbWork": False,
            },
            fairnessWraparound={
                "perCycleCounts": fairness_counts,
                "uniqueAccountsDiscovered": len(fairness_seen),
                "allFiveReached": len(fairness_seen) == 5,
            },
            oldSignalsExecuted=old_executed,
            sentinelExecuted=sentinel_executed,
            perPassDispatchedCounts=per_pass_dispatched,
            maxAccountsPerPass=max_per_pass,
            uniqueAccountsProcessed=unique_completed,
            duplicateCompletions=duplicate_completions,
            duplicateClaims=duplicate_claims,
            maintenanceBounded={
                "limit": limit,
                "dispatched": maint_sent,
                "kinds": [kind.value for _, kind in maint_disp.dispatched],
            },
            intentBounded={"limit": 1, "discovered": len(bounded_intents)},
            independentReadback={
                "runsPersisted": runs_persisted,
                "tasksPersisted": tasks_persisted,
                "tasksSucceeded": tasks_succeeded,
                "pendingIntentsPersisted": intents_persisted,
                "maintenanceOpsPersisted": maint_ops_persisted,
                "dbWorkPreserved": all(
                    (
                        runs_persisted == 6,
                        tasks_persisted == 6,
                        intents_persisted == 2,
                        maint_ops_persisted == 4,
                    )
                ),
            },
            pgSchemaDropped=audit["pgSchemaDropped"],
            status="passed" if passed else "failed",
        )
    finally:
        if worker is not None and worker.pid:
            worker.terminate()
            worker.join(5)
            if worker.is_alive():
                worker.kill()
                worker.join(5)
            result["workerStopped"] = not worker.is_alive()
        if app is not None:
            app.close()
        result["cleanedKeys"] = cleanup_probe_keys(settings, namespace)
        result["residualKeys"] = residual_probe_keys(settings, namespace)
        if result["residualKeys"] != {"5": 0, "6": 0}:
            result["status"] = "failed"
    return result


def old_signal_recovery(settings: CelerySettings) -> dict:
    return asyncio.run(_run_bq03_async(settings))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=None, help="Optional JSON evidence output path")
    parser.add_argument("--baseline", action="store_true", help="Baseline mode for pre-BE-2 revision only")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    result: dict = {
        "timestamp": datetime.now(UTC).isoformat(),
        "stage": "before" if args.baseline else "after",
        "unit": "BE-2c",
        "findingId": "bq-01-03-backlog-freshness-coalescing-recovery",
        "scenarioId": "BQ-01..03",
        "input": (
            "BQ-01: 3 beat entries + 3 expired + PG rediscovery; "
            "BQ-02: 8 contenders + long-pass renewal/loss + PG deferred/fencing/claim; "
            "BQ-03: 6 old no-expiry signals + 5 ready/1 succeeded tasks + 2 intents + 4 maint ops (limit=2)"
        ),
        "environmentFingerprint": "existing-local-redis-db5-db6;existing-local-pg-owned-schema",
        "expected": (
            "BQ-01 wire expires<=60s & PG rediscovery; "
            "BQ-02 coalesced single-active & PG deferred/fencing/claim safety; "
            "BQ-03 bounded feed<=2, fairness wraparound, 0 duplicate results, PG preserved"
        ),
        "productionBacklogClosed": False,
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=SERVICE_ROOT, text=True).strip(),
        "codeFingerprint": hashlib.sha256(
            b"".join(
                (SERVICE_ROOT / path).read_bytes()
                for path in (
                    "src/workers/app_factory.py",
                    "src/workers/dispatch_guard.py",
                    "src/workers/tasks/metrica_parse.py",
                    "src/workers/tasks/metrica_maintenance.py",
                    "src/core/services/parse_dispatch_service.py",
                    "src/core/services/maintenance_dispatch_service.py",
                    "src/core/services/parse_intent_replay_service.py",
                    "src/repositories/metrica_parse_task_repository.py",
                    "tests/runtime/backlog_recovery.py",
                )
            )
        ).hexdigest(),
        "versions": {name: importlib.metadata.version(name) for name in ("celery", "kombu", "redis", "sqlalchemy")},
    }
    try:
        values: dict = {"_env_file": None, **dotenv_values(SERVICE_ROOT / ".env")}
        settings = CelerySettings(**values)
        bq01 = freshness(settings, expect_expiry=not args.baseline)
        result.update(bq01)
        result["bq01"] = bq01
        if not args.baseline:
            result["scenarioId"] = "BQ-01..03"
            bq02 = coalescing(settings)
            bq03 = old_signal_recovery(settings)
            result["coalescing"] = bq02
            result["bq02"] = bq02
            result["bq03"] = bq03
            all_passed = bq01["status"] == "passed" and bq02["status"] == "passed" and bq03["status"] == "passed"
            result["status"] = "passed" if all_passed else "failed"
            result["actual"] = (
                f"BQ-01={bq01['status']} (fresh={bq01.get('freshExecuted')}, expired={bq01.get('expiredExecuted')}, "
                f"pg={bq01.get('pgRediscovery', {}).get('status')}); "
                f"BQ-02={bq02['status']} (maxActive={bq02.get('maximumActive')}, "
                f"pg={bq02.get('longPassAndPg', {}).get('status')}); "
                f"BQ-03={bq03['status']} (passes={bq03.get('perPassDispatchedCounts')}, "
                f"unique={bq03.get('uniqueAccountsProcessed')}, dupClaims={bq03.get('duplicateClaims')})"
            )
            result["keys"] = [bq01["route"], bq02["route"], bq03["route"]]
    except Exception as error:
        result.update(status="blocked", error=type(error).__name__)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
