"""IT-DC (DC-01..03): durable handoff, crash windows, concurrent claims, maintenance wait, and rollback on real PG."""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from clients.nats.consumers.parse_run import ParseRunConsumer
from clients.nats.handlers.parse_run import ParseRunHandler
from core.entities.metrica_maintenance import WorkKind
from core.entities.metrica_parse import ParseKind, TaskStatus
from core.entities.metrica_stats import StatRow
from core.protocols.repositories.metrica_parse import LeaseLostError
from core.schemas.clients.yandex_service import MetricaBinding
from core.schemas.parse import ParseEnqueueInDto
from core.services.parse_date_resolver import DateRangeResolver
from core.services.parse_decomposer import TaskDecomposer
from core.services.parse_dispatch_service import ParseDispatchService
from core.services.parse_enqueue_service import ParseEnqueueService
from core.services.parse_intent_replay_service import ParseIntentReplayService
from core.services.parse_job_factory import ParseJob
from core.services.parse_retry_policy import RetryPolicy
from core.services.parse_task_runner import TaskRunner
from models import (
    metrica_page_stats,
    metrica_parse_runs,
    metrica_parse_tasks,
    metrica_pending_parse_intents,
)
from repositories.metrica_maintenance_storage_repository import MaintenanceStorageRepository
from repositories.metrica_parse_task_repository import ParseTaskRepository
from repositories.metrica_pending_parse_repository import PendingParseIntentRepository
from repositories.metrica_stats_repository import StatsRepository
from settings import NatsSettings

pytestmark = pytest.mark.infrastructure

FIXED_NOW = datetime(2026, 10, 26, 12, tzinfo=UTC)


def _binding(
    equestrian_id: UUID,
    account_id: UUID | None,
    *,
    counter_id: str | None = "7001",
    binding_generation: int = 1,
    cleanup_requested_seq: int = 0,
    cleanup_completed_seq: int = 0,
) -> MetricaBinding:
    counter = (
        {"counter_id": counter_id, "equestrian_id": equestrian_id, "yandex_account": {"id": account_id}}
        if account_id is not None and counter_id is not None
        else None
    )
    return MetricaBinding.model_validate(
        {
            "binding_generation": binding_generation,
            "cleanup_requested_seq": cleanup_requested_seq,
            "cleanup_completed_seq": cleanup_completed_seq,
            "counter": counter,
        }
    )


def _command_bytes(job_id: UUID, equestrian_id: UUID, *, day: str = "2026-10-25") -> bytes:
    return json.dumps(
        {
            "schema_version": 1,
            "occurred_at": "2026-10-26T00:00:00Z",
            "job_id": str(job_id),
            "provider": "ya_metrica",
            "equestrian_id": str(equestrian_id),
            "trigger": "schedule",
            "window": {"mode": "explicit", "date_from": day, "date_to": day},
            "params": {},
        }
    ).encode()


def _fake_nats_msg(payload: bytes) -> MagicMock:
    msg = MagicMock(
        data=payload,
        headers={"Authorization": "Bearer TOKEN_SECRET"},
        subject="commands.parse.ya_metrica.run",
    )
    msg.ack, msg.nak, msg.term = AsyncMock(), AsyncMock(), AsyncMock()
    return msg


def _make_stub_job_factory() -> Any:
    return SimpleNamespace(
        create=AsyncMock(side_effect=lambda *, task: ParseJob(task=task, access_token="TOKEN_SECRET"))
    )


def _make_stub_ingestion(side_effect: Any = None) -> Any:
    return SimpleNamespace(ingest=AsyncMock(side_effect=side_effect))


def _make_enqueue_service(
    session: AsyncSession,
    *,
    binding: MetricaBinding,
    dispatcher: Any = None,
    transaction: Any = None,
) -> ParseEnqueueService:
    return ParseEnqueueService(
        yandex_client=SimpleNamespace(get_metrica_binding=AsyncMock(return_value=binding)),
        transaction=transaction if transaction is not None else session,
        intent_repository=PendingParseIntentRepository(session),
        pages_repository=StatsRepository(session, ParseKind.PAGES),
        search_queries_repository=StatsRepository(session, ParseKind.SEARCH_QUERIES),
        date_resolver=DateRangeResolver(clock=lambda: FIXED_NOW),
        decomposer=TaskDecomposer(),
        dispatcher=dispatcher if dispatcher is not None else SimpleNamespace(dispatch_account=AsyncMock()),
        max_attempts=3,
    )


async def test_dc01_crash_before_commit_sends_no_ack_and_rollback_invisible_to_new_session(
    pg_engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    equestrian_id, account_id, job_id = uuid4(), uuid4(), uuid4()
    binding = _binding(equestrian_id, account_id)
    payload = _command_bytes(job_id, equestrian_id)

    dispatcher = SimpleNamespace(dispatch_account=AsyncMock())
    async with AsyncSession(pg_engine) as session:

        @asynccontextmanager
        async def failing_commit():
            async with session.begin():
                yield
                raise RuntimeError(f"commit aborted account={account_id} TOKEN_SECRET")

        service = _make_enqueue_service(
            session,
            binding=binding,
            dispatcher=dispatcher,
            transaction=SimpleNamespace(begin=failing_commit),
        )
        consumer = ParseRunConsumer(
            client=MagicMock(),
            settings=NatsSettings.model_validate({}),
            handler=ParseRunHandler(service=service),
        )
        msg = _fake_nats_msg(payload)
        with caplog.at_level(logging.INFO):
            await consumer._process_message(msg)

    msg.ack.assert_not_awaited()
    msg.term.assert_not_awaited()
    msg.nak.assert_awaited_once()
    dispatcher.dispatch_account.assert_not_awaited()
    assert f"job_id={job_id}" in caplog.text
    assert "outcome=retry" in caplog.text
    assert str(account_id) not in caplog.text
    assert "TOKEN_SECRET" not in caplog.text

    # Independent DB session MUST see zero persisted rows after rollback.
    async with AsyncSession(pg_engine) as verify_session:
        intent_count = await verify_session.scalar(
            select(func.count())
            .select_from(metrica_pending_parse_intents)
            .where(metrica_pending_parse_intents.c.job_id == job_id)
        )
        run_count = await verify_session.scalar(
            select(func.count()).select_from(metrica_parse_runs).where(metrica_parse_runs.c.job_id == job_id)
        )
        task_count = await verify_session.scalar(
            select(func.count())
            .select_from(metrica_parse_tasks)
            .where(metrica_parse_tasks.c.equestrian_id == equestrian_id)
        )
        assert intent_count == 0
        assert run_count == 0
        assert task_count == 0

    # Redelivery after the pre-commit failure succeeds and persists durable rows.
    async with AsyncSession(pg_engine) as retry_session:
        service = _make_enqueue_service(retry_session, binding=binding, dispatcher=dispatcher)
        consumer = ParseRunConsumer(
            client=MagicMock(),
            settings=NatsSettings.model_validate({}),
            handler=ParseRunHandler(service=service),
        )
        retry_msg = _fake_nats_msg(payload)
        await consumer._process_message(retry_msg)

    retry_msg.ack.assert_awaited_once()
    retry_msg.nak.assert_not_awaited()
    dispatcher.dispatch_account.assert_awaited_once_with(account_id)

    async with AsyncSession(pg_engine) as verify_after:
        intent_status = await verify_after.scalar(
            select(metrica_pending_parse_intents.c.status).where(metrica_pending_parse_intents.c.job_id == job_id)
        )
        run_id = await verify_after.scalar(
            select(metrica_parse_runs.c.id).where(metrica_parse_runs.c.job_id == job_id)
        )
        task_statuses = list(
            (
                await verify_after.execute(
                    select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.run_id == run_id)
                )
            ).scalars()
        )
        assert intent_status == "admitted"
        assert run_id is not None
        assert task_statuses == [TaskStatus.QUEUED, TaskStatus.QUEUED]


async def test_dc02_crash_after_commit_before_celery_publish_recovers_via_dispatch_and_runner(
    pg_engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    equestrian_id, account_id, job_id = uuid4(), uuid4(), uuid4()
    binding = _binding(equestrian_id, account_id)
    payload = _command_bytes(job_id, equestrian_id)

    failing_dispatcher = SimpleNamespace(
        dispatch_account=AsyncMock(
            side_effect=RuntimeError(f"redis://user:TOKEN_SECRET@eqsitecms-redis:6379/5 account={account_id}")
        )
    )
    async with AsyncSession(pg_engine) as session:
        service = _make_enqueue_service(session, binding=binding, dispatcher=failing_dispatcher)
        consumer = ParseRunConsumer(
            client=MagicMock(),
            settings=NatsSettings.model_validate({}),
            handler=ParseRunHandler(service=service),
        )
        msg = _fake_nats_msg(payload)
        with caplog.at_level(logging.INFO):
            await consumer._process_message(msg)

    msg.ack.assert_awaited_once()
    msg.nak.assert_not_awaited()
    assert "Parse dispatch failed after commit:" in caplog.text
    assert f"job_id={job_id}" in caplog.text
    assert str(account_id) not in caplog.text
    assert "TOKEN_SECRET" not in caplog.text

    # Periodic dispatch recovers the committed tasks without any second NATS message.
    async with AsyncSession(pg_engine) as dispatch_session:
        dispatch_service = ParseDispatchService(
            task_repository=ParseTaskRepository(dispatch_session),
            transaction=dispatch_session,
            yandex_client=SimpleNamespace(get_metrica_binding=AsyncMock(return_value=binding)),
        )
        accounts = await dispatch_service.collect_ready_accounts(limit=10)
    assert accounts == [account_id]

    # Run all queued DB tasks to terminal succeeded status and confirm via independent DB session.
    caplog.clear()
    for worker_idx in range(2):
        async with AsyncSession(pg_engine) as run_session:
            task_repo = ParseTaskRepository(run_session)
            dispatch_service = ParseDispatchService(
                task_repository=task_repo,
                transaction=run_session,
                yandex_client=SimpleNamespace(get_metrica_binding=AsyncMock(return_value=binding)),
            )
            runner = TaskRunner(
                task_repository=task_repo,
                dispatch_service=dispatch_service,
                pages_repository=StatsRepository(run_session, ParseKind.PAGES),
                search_queries_repository=StatsRepository(run_session, ParseKind.SEARCH_QUERIES),
                transaction=run_session,
                job_factory=_make_stub_job_factory(),
                ingestion=_make_stub_ingestion(),
                retry_policy=RetryPolicy(),
                lease_seconds=300,
                clock=lambda: FIXED_NOW,
            )
            with caplog.at_level(logging.INFO):
                outcome = await runner.run_next_for_account(account_id, locked_by=f"worker-{worker_idx}")
            assert outcome.has_more == (worker_idx == 0)

    assert f"job_id={job_id}" in caplog.text
    assert "outcome=completed" in caplog.text
    assert str(account_id) not in caplog.text
    assert "TOKEN_SECRET" not in caplog.text

    async with AsyncSession(pg_engine) as verify_session:
        run_id = await verify_session.scalar(
            select(metrica_parse_runs.c.id).where(metrica_parse_runs.c.job_id == job_id)
        )
        rows = (
            await verify_session.execute(
                select(metrica_parse_tasks.c.status, metrica_parse_tasks.c.finished_at).where(
                    metrica_parse_tasks.c.run_id == run_id
                )
            )
        ).all()
        assert len(rows) == 2
        assert all(status == TaskStatus.SUCCEEDED and finished_at is not None for status, finished_at in rows)


async def test_dc02_crash_after_commit_before_ack_deduplicates_redelivery_without_second_run(
    pg_engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    equestrian_id, account_id, job_id = uuid4(), uuid4(), uuid4()
    binding = _binding(equestrian_id, account_id)
    payload = _command_bytes(job_id, equestrian_id)

    # First delivery commits durable run/tasks, but consumer crashes before sending ACK.
    first_dispatcher = SimpleNamespace(dispatch_account=AsyncMock())
    async with AsyncSession(pg_engine) as first_session:
        first_service = _make_enqueue_service(first_session, binding=binding, dispatcher=first_dispatcher)
        await ParseRunHandler(service=first_service).handle(payload=payload)
    first_dispatcher.dispatch_account.assert_awaited_once_with(account_id)

    async with AsyncSession(pg_engine) as snap_session:
        initial_run_id = await snap_session.scalar(
            select(metrica_parse_runs.c.id).where(metrica_parse_runs.c.job_id == job_id)
        )
        initial_task_ids = set(
            (
                await snap_session.execute(
                    select(metrica_parse_tasks.c.id).where(metrica_parse_tasks.c.run_id == initial_run_id)
                )
            ).scalars()
        )
        assert initial_run_id is not None and len(initial_task_ids) == 2

    # Redelivery with the same job_id deduplicates to outcome=duplicate -> ACK, no second run, no second dispatch.
    caplog.clear()
    second_dispatcher = SimpleNamespace(dispatch_account=AsyncMock())
    async with AsyncSession(pg_engine) as second_session:
        second_service = _make_enqueue_service(second_session, binding=binding, dispatcher=second_dispatcher)
        consumer = ParseRunConsumer(
            client=MagicMock(),
            settings=NatsSettings.model_validate({}),
            handler=ParseRunHandler(service=second_service),
        )
        redelivery_msg = _fake_nats_msg(payload)
        with caplog.at_level(logging.INFO):
            await consumer._process_message(redelivery_msg)

    redelivery_msg.ack.assert_awaited_once()
    redelivery_msg.nak.assert_not_awaited()
    redelivery_msg.term.assert_not_awaited()
    second_dispatcher.dispatch_account.assert_not_awaited()
    assert f"outcome=duplicate job_id={job_id}" in caplog.text

    async with AsyncSession(pg_engine) as verify_session:
        runs = list(
            (
                await verify_session.execute(
                    select(metrica_parse_runs.c.id).where(metrica_parse_runs.c.job_id == job_id)
                )
            ).scalars()
        )
        tasks = set(
            (
                await verify_session.execute(
                    select(metrica_parse_tasks.c.id).where(metrica_parse_tasks.c.equestrian_id == equestrian_id)
                )
            ).scalars()
        )
        assert runs == [initial_run_id]
        assert tasks == initial_task_ids


@pytest.mark.parametrize("same_tenant", [True, False])
async def test_dc02_concurrent_claims_across_two_sessions_allow_at_most_one_running_per_account(
    pg_engine: AsyncEngine, same_tenant: bool
) -> None:
    account_id = uuid4()
    tenant_a = uuid4()
    tenant_b = tenant_a if same_tenant else uuid4()
    binding_a = _binding(tenant_a, account_id, counter_id="8001")
    binding_b = _binding(tenant_b, account_id, counter_id="8002" if not same_tenant else "8001")

    async with AsyncSession(pg_engine) as seed_session:
        await _make_enqueue_service(seed_session, binding=binding_a).enqueue(
            data=ParseEnqueueInDto(equestrian_id=tenant_a, date_from=date(2026, 10, 25), date_to=date(2026, 10, 25)),
            job_id=uuid4(),
        )
        if not same_tenant:
            await _make_enqueue_service(seed_session, binding=binding_b).enqueue(
                data=ParseEnqueueInDto(
                    equestrian_id=tenant_b, date_from=date(2026, 10, 25), date_to=date(2026, 10, 25)
                ),
                job_id=uuid4(),
            )

    bindings = {tenant_a: binding_a, tenant_b: binding_b}
    barrier = asyncio.Barrier(2)

    async def worker_claim(worker_name: str, target_tenant: UUID):
        async with AsyncSession(pg_engine) as session:
            repo = ParseTaskRepository(session)
            await barrier.wait()
            async with session.begin():
                return await repo.claim(
                    account_id,
                    equestrian_id=target_tenant,
                    lifecycle=bindings[target_tenant].lifecycle(),
                    locked_by=worker_name,
                    lease_seconds=300,
                )

    async with asyncio.timeout(10):
        claimed_a, claimed_b = await asyncio.gather(
            worker_claim("worker-a", tenant_a),
            worker_claim("worker-b", tenant_b),
        )

    winners = [task for task in (claimed_a, claimed_b) if task is not None]
    assert len(winners) == 1

    async with AsyncSession(pg_engine) as verify_session:
        running_rows = (
            await verify_session.execute(
                select(metrica_parse_tasks.c.id, metrica_parse_tasks.c.locked_by).where(
                    metrica_parse_tasks.c.yandex_account_id == account_id,
                    metrica_parse_tasks.c.status == TaskStatus.RUNNING,
                )
            )
        ).all()
        queued_count = await verify_session.scalar(
            select(func.count())
            .select_from(metrica_parse_tasks)
            .where(
                metrica_parse_tasks.c.yandex_account_id == account_id,
                metrica_parse_tasks.c.status == TaskStatus.QUEUED,
            )
        )
        assert len(running_rows) == 1
        assert running_rows[0][0] == winners[0].id
        assert queued_count == (1 if same_tenant else 3)


async def test_dc03_maintenance_wait_distinguished_from_ack_and_replayed_to_persisted_terminal_success(
    pg_engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    equestrian_id, account_id, job_id = uuid4(), uuid4(), uuid4()
    entity_id = uuid4()
    # Active maintenance: local pending cleanup op + uncompleted cleanup_seq.
    blocked_binding = _binding(
        equestrian_id,
        account_id,
        binding_generation=2,
        cleanup_requested_seq=3,
        cleanup_completed_seq=2,
    )
    unblocked_binding = _binding(
        equestrian_id,
        account_id,
        binding_generation=2,
        cleanup_requested_seq=3,
        cleanup_completed_seq=3,
    )
    payload = _command_bytes(job_id, equestrian_id)

    async with AsyncSession(pg_engine) as setup_session:
        async with setup_session.begin():
            storage = MaintenanceStorageRepository(setup_session)
            await storage.save_operation(
                equestrian_id, uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=3, binding_generation=2
            )

    dispatcher = SimpleNamespace(dispatch_account=AsyncMock())
    async with AsyncSession(pg_engine) as session:
        service = _make_enqueue_service(session, binding=blocked_binding, dispatcher=dispatcher)
        consumer = ParseRunConsumer(
            client=MagicMock(),
            settings=NatsSettings.model_validate({}),
            handler=ParseRunHandler(service=service),
        )
        msg = _fake_nats_msg(payload)
        with caplog.at_level(logging.INFO):
            await consumer._process_message(msg)

    msg.ack.assert_awaited_once()
    dispatcher.dispatch_account.assert_not_awaited()
    assert f"Parse command ack: outcome=waiting job_id={job_id} run_id=None task_ids=None" in caplog.text
    assert "outcome=enqueued" not in caplog.text
    assert str(account_id) not in caplog.text

    # Independent DB session confirms ACK != execution/success: pending intent exists, 0 runs/tasks.
    async with AsyncSession(pg_engine) as verify_wait:
        wait_status = await verify_wait.scalar(
            select(metrica_pending_parse_intents.c.status).where(metrica_pending_parse_intents.c.job_id == job_id)
        )
        wait_runs = await verify_wait.scalar(
            select(func.count()).select_from(metrica_parse_runs).where(metrica_parse_runs.c.job_id == job_id)
        )
        assert wait_status == "pending"
        assert wait_runs == 0

    # While maintenance is still active, replay defers without admitting any run.
    async with AsyncSession(pg_engine) as replay_wait_session:
        replay_wait = ParseIntentReplayService(
            intent_repository=PendingParseIntentRepository(replay_wait_session),
            enqueue_service=_make_enqueue_service(replay_wait_session, binding=blocked_binding, dispatcher=dispatcher),
            transaction=replay_wait_session,
            retry_seconds=1,
            clock=lambda: FIXED_NOW,
        )
        assert await replay_wait.replay_ready(limit=10) == 0

    # Complete maintenance operation and make intent due for replay.
    async with AsyncSession(pg_engine) as finish_maint_session:
        async with finish_maint_session.begin():
            from models import metrica_maintenance_operations, metrica_tenant_gates

            await finish_maint_session.execute(
                update(metrica_maintenance_operations)
                .where(metrica_maintenance_operations.c.equestrian_id == equestrian_id)
                .values(status="completed")
            )
            await finish_maint_session.execute(
                update(metrica_tenant_gates)
                .where(metrica_tenant_gates.c.equestrian_id == equestrian_id)
                .values(cleanup_completed_seq=3)
            )
            await finish_maint_session.execute(
                update(metrica_pending_parse_intents)
                .where(metrica_pending_parse_intents.c.job_id == job_id)
                .values(next_attempt_at=FIXED_NOW - timedelta(seconds=5))
            )

    caplog.clear()
    async with AsyncSession(pg_engine) as replay_ok_session:
        replay_ok = ParseIntentReplayService(
            intent_repository=PendingParseIntentRepository(replay_ok_session),
            enqueue_service=_make_enqueue_service(replay_ok_session, binding=unblocked_binding, dispatcher=dispatcher),
            transaction=replay_ok_session,
            retry_seconds=60,
            clock=lambda: FIXED_NOW,
        )
        with caplog.at_level(logging.INFO):
            admitted = await replay_ok.replay_ready(limit=10)
    assert admitted == 1
    assert f"outcome=enqueued job_id={job_id}" in caplog.text

    # Confirm persisted run & queued tasks, then run worker to persisted terminal state with stats row.
    async with AsyncSession(pg_engine) as verify_admitted:
        run_id = await verify_admitted.scalar(
            select(metrica_parse_runs.c.id).where(metrica_parse_runs.c.job_id == job_id)
        )
        assert run_id is not None

    async def _ingest_one_page(*, job: ParseJob, locked_by: str) -> None:
        if job.task.kind == ParseKind.PAGES:
            async with AsyncSession(pg_engine) as ingest_session:
                async with ingest_session.begin():
                    await StatsRepository(ingest_session, ParseKind.PAGES).upsert(
                        [
                            StatRow(
                                equestrian_id=equestrian_id,
                                entity_id=entity_id,
                                stat_date=date(2026, 10, 25),
                                visits=10,
                                users=8,
                                pageviews=15,
                                bounces=1,
                                visit_duration_seconds=120,
                                parse_task_id=job.task.id,
                            )
                        ]
                    )

    for idx in range(2):
        async with AsyncSession(pg_engine) as run_session:
            task_repo = ParseTaskRepository(run_session)
            runner = TaskRunner(
                task_repository=task_repo,
                dispatch_service=ParseDispatchService(
                    task_repository=task_repo,
                    transaction=run_session,
                    yandex_client=SimpleNamespace(get_metrica_binding=AsyncMock(return_value=unblocked_binding)),
                ),
                pages_repository=StatsRepository(run_session, ParseKind.PAGES),
                search_queries_repository=StatsRepository(run_session, ParseKind.SEARCH_QUERIES),
                transaction=run_session,
                job_factory=_make_stub_job_factory(),
                ingestion=_make_stub_ingestion(_ingest_one_page),
                retry_policy=RetryPolicy(),
                lease_seconds=300,
                clock=lambda: FIXED_NOW,
            )
            await runner.run_next_for_account(account_id, locked_by=f"replay-worker-{idx}")

    async with AsyncSession(pg_engine) as verify_terminal:
        intent_status = await verify_terminal.scalar(
            select(metrica_pending_parse_intents.c.status).where(metrica_pending_parse_intents.c.job_id == job_id)
        )
        task_statuses = list(
            (
                await verify_terminal.execute(
                    select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.run_id == run_id)
                )
            ).scalars()
        )
        stat_visits = await verify_terminal.scalar(
            select(metrica_page_stats.c.visits).where(
                metrica_page_stats.c.equestrian_id == equestrian_id,
                metrica_page_stats.c.page_id == entity_id,
            )
        )
        assert intent_status == "admitted"
        assert task_statuses == [TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED]
        assert stat_visits == 10


async def test_dc03_claim_and_reconcile_rollbacks_are_invisible_to_independent_sessions(
    pg_engine: AsyncEngine,
) -> None:
    equestrian_id, account_id, job_id = uuid4(), uuid4(), uuid4()
    binding = _binding(equestrian_id, account_id)

    async with AsyncSession(pg_engine) as seed_session:
        enqueued = await _make_enqueue_service(seed_session, binding=binding).enqueue(
            data=ParseEnqueueInDto(
                equestrian_id=equestrian_id, date_from=date(2026, 10, 25), date_to=date(2026, 10, 25)
            ),
            job_id=job_id,
        )
    assert enqueued is not None
    pages_task_id = next(t.id for t in enqueued.tasks if t.kind == ParseKind.PAGES)
    other_task_id = next(t.id for t in enqueued.tasks if t.kind == ParseKind.SEARCH_QUERIES)

    # 1. Claim rollback: session A claims and rolls back; session B still sees queued and can claim.
    async with AsyncSession(pg_engine) as session_a:
        repo_a = ParseTaskRepository(session_a)
        tx_a = await session_a.begin()
        claimed_a = await repo_a.claim(
            account_id,
            equestrian_id=equestrian_id,
            lifecycle=binding.lifecycle(),
            locked_by="rolled-back-worker",
            lease_seconds=300,
        )
        assert claimed_a is not None
        await tx_a.rollback()

    async with AsyncSession(pg_engine) as verify_after_claim_rb:
        status, locked_by = (
            await verify_after_claim_rb.execute(
                select(metrica_parse_tasks.c.status, metrica_parse_tasks.c.locked_by).where(
                    metrica_parse_tasks.c.id == claimed_a.id
                )
            )
        ).one()
        assert status == TaskStatus.QUEUED
        assert locked_by is None

    # 2. Seed existing stats row, fail finalize after reconcile -> rollback preserves row & task not succeeded.
    existing_entity = uuid4()
    async with AsyncSession(pg_engine) as stats_seed:
        async with stats_seed.begin():
            await StatsRepository(stats_seed, ParseKind.PAGES).upsert(
                [
                    StatRow(
                        equestrian_id=equestrian_id,
                        entity_id=existing_entity,
                        stat_date=date(2026, 10, 25),
                        visits=42,
                        users=20,
                        pageviews=50,
                        bounces=2,
                        visit_duration_seconds=90,
                        parse_task_id=other_task_id,
                    )
                ]
            )

    async with AsyncSession(pg_engine) as run_session:
        real_repo = ParseTaskRepository(run_session)

        class _FailingMarkSucceededRepo(ParseTaskRepository):
            async def mark_succeeded(self, task_id: UUID, *, locked_by: str, rows_deleted: int = 0) -> None:
                raise LeaseLostError("simulated lease loss during finalize")

        failing_repo = _FailingMarkSucceededRepo(run_session)
        runner = TaskRunner(
            task_repository=failing_repo,
            dispatch_service=ParseDispatchService(
                task_repository=real_repo,
                transaction=run_session,
                yandex_client=SimpleNamespace(get_metrica_binding=AsyncMock(return_value=binding)),
            ),
            pages_repository=StatsRepository(run_session, ParseKind.PAGES),
            search_queries_repository=StatsRepository(run_session, ParseKind.SEARCH_QUERIES),
            transaction=run_session,
            job_factory=_make_stub_job_factory(),
            ingestion=_make_stub_ingestion(),
            retry_policy=RetryPolicy(),
            lease_seconds=300,
            clock=lambda: FIXED_NOW,
        )
        outcome = await runner.run_next_for_account(account_id, locked_by="stale-worker")
    assert not outcome.has_more

    # Independent DB session confirms reconcile deletion was rolled back and task is NOT succeeded.
    async with AsyncSession(pg_engine) as verify_rb:
        preserved_visits = await verify_rb.scalar(
            select(metrica_page_stats.c.visits).where(
                metrica_page_stats.c.equestrian_id == equestrian_id,
                metrica_page_stats.c.page_id == existing_entity,
            )
        )
        task_status = await verify_rb.scalar(
            select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.id == pages_task_id)
        )
        assert preserved_visits == 42
        assert task_status != TaskStatus.SUCCEEDED
