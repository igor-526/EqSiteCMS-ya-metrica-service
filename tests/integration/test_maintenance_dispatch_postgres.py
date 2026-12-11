"""Durable maintenance & bounded parse dispatch PostgreSQL acceptance fixtures."""

from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from core.entities import DateMode, ParseKind, ParseRun, ParseTask, TaskStatus
from core.entities.metrica_maintenance import WorkKind
from core.schemas.clients.yandex_service import BindingAccount, MetricaBinding, MetricaCounterBinding
from core.services.maintenance_dispatch_service import MaintenanceDispatchService
from core.services.parse_dispatch_service import DispatchCursor, ParseDispatchService
from models import metrica_maintenance_operations as operations
from models import metrica_parse_tasks
from repositories.metrica_maintenance_dispatch_repository import MaintenanceDispatchRepository
from repositories.metrica_maintenance_storage_repository import MaintenanceStorageRepository
from repositories.metrica_parse_run_repository import ParseRunRepository
from repositories.metrica_parse_task_repository import ParseTaskRepository

pytestmark = pytest.mark.infrastructure


class _StaticYandexClient:
    def __init__(self, bindings: dict[UUID, MetricaBinding]) -> None:
        self._bindings = bindings

    async def get_metrica_binding(self, *, equestrian_id: UUID) -> MetricaBinding:
        return self._bindings[equestrian_id]

    async def get_enc_access_token(self, *, account_id: UUID):
        raise AssertionError("integration fixture never requests provider tokens")


class _RecordingMaintenanceDispatcher:
    def __init__(self) -> None:
        self.dispatched: list[tuple[UUID, WorkKind]] = []

    async def dispatch_maintenance(self, tenant: UUID, *, kind: WorkKind) -> None:
        self.dispatched.append((tenant, kind))


def _binding(
    tenant: UUID,
    account: UUID,
    *,
    counter_id: str,
    cleanup_requested_seq: int = 0,
    cleanup_completed_seq: int = 0,
) -> MetricaBinding:
    return MetricaBinding(
        counter=MetricaCounterBinding(
            counter_id=counter_id,
            equestrian_id=tenant,
            yandex_account=BindingAccount(id=account),
        ),
        binding_generation=1,
        cleanup_requested_seq=cleanup_requested_seq,
        cleanup_completed_seq=cleanup_completed_seq,
    )


async def test_lost_signal_rediscovery_live_expired_lease_and_blocked_prefix(pg_engine):
    tenant, operation, next_operation = uuid4(), uuid4(), uuid4()
    async with AsyncSession(pg_engine) as session:
        storage = MaintenanceStorageRepository(session)
        discovery = MaintenanceDispatchRepository(session)
        async with session.begin():
            await storage.save_operation(tenant, operation, kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1)
            await storage.save_operation(
                tenant, next_operation, kind=WorkKind.CLEANUP, cleanup_seq=2, binding_generation=2
            )
        for _ in range(2):
            async with session.begin():
                assert await discovery.ready_tenants(kind=WorkKind.CLEANUP, limit=100) == [tenant]
        async with session.begin():
            assert await storage.claim(tenant, owner=uuid4(), lease_seconds=60) is not None
        async with session.begin():
            assert await discovery.ready_tenants(kind=WorkKind.CLEANUP, limit=100) == []
            await session.execute(
                update(operations)
                .where(operations.c.id == operation)
                .values(lease_expires_at=func.clock_timestamp() - timedelta(seconds=1))
            )
        async with session.begin():
            assert await discovery.ready_tenants(kind=WorkKind.CLEANUP, limit=100) == [tenant]
            await session.execute(
                update(operations).where(operations.c.id == operation).values(status="failed_blocked")
            )
        async with session.begin():
            assert await discovery.ready_tenants(kind=WorkKind.CLEANUP, limit=100) == []


async def test_merge_discovery_does_not_bypass_collecting_head_or_cleanup(pg_engine):
    tenant, first, second = uuid4(), uuid4(), uuid4()
    async with AsyncSession(pg_engine) as session:
        storage = MaintenanceStorageRepository(session)
        discovery = MaintenanceDispatchRepository(session)
        async with session.begin():
            await storage.save_operation(tenant, first, kind=WorkKind.MERGE, normalization_revision=1)
            await storage.save_operation(tenant, second, kind=WorkKind.MERGE, normalization_revision=2)
            await storage.seal(tenant, second, part_count=0)
        async with session.begin():
            assert await discovery.ready_tenants(kind=WorkKind.MERGE, limit=100) == []
            await storage.seal(tenant, first, part_count=0)
        async with session.begin():
            assert await discovery.ready_tenants(kind=WorkKind.MERGE, limit=1) == [tenant]
            await storage.save_operation(tenant, uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1)
        async with session.begin():
            assert await discovery.ready_tenants(kind=WorkKind.MERGE, limit=100) == []


async def test_bounded_waiting_heads_do_not_starve_other_tenants(pg_engine):
    tenants = [uuid4(), uuid4(), uuid4()]
    async with AsyncSession(pg_engine) as session:
        storage = MaintenanceStorageRepository(session)
        discovery = MaintenanceDispatchRepository(session)
        async with session.begin():
            for tenant in tenants:
                await storage.save_operation(
                    tenant, uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1
                )
        discovered = []
        for _ in tenants:
            async with session.begin():
                discovered.extend(await discovery.ready_tenants(kind=WorkKind.CLEANUP, limit=1))
        assert set(discovered) == set(tenants)


async def test_maintenance_dispatch_service_combined_limit_and_cleanup_priority_postgres(pg_engine):
    cleanup_tenants = [uuid4(), uuid4()]
    merge_tenants = [uuid4(), uuid4()]
    async with AsyncSession(pg_engine) as seed_session:
        storage = MaintenanceStorageRepository(seed_session)
        async with seed_session.begin():
            for tenant in cleanup_tenants:
                await storage.save_operation(
                    tenant, uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1
                )
            for tenant in merge_tenants:
                op_id = uuid4()
                await storage.save_operation(tenant, op_id, kind=WorkKind.MERGE, normalization_revision=1)
                await storage.seal(tenant, op_id, part_count=0)

    async with AsyncSession(pg_engine) as run_session:
        disp_two = _RecordingMaintenanceDispatcher()
        service = MaintenanceDispatchService(
            repository=MaintenanceDispatchRepository(run_session),
            transaction=run_session,
            dispatcher=disp_two,
            merge_available=True,
        )
        assert await service.dispatch_ready(limit=2) == 2
        assert [kind for _, kind in disp_two.dispatched] == [WorkKind.CLEANUP, WorkKind.CLEANUP]

        disp_three = _RecordingMaintenanceDispatcher()
        service_three = MaintenanceDispatchService(
            repository=MaintenanceDispatchRepository(run_session),
            transaction=run_session,
            dispatcher=disp_three,
            merge_available=True,
        )
        assert await service_three.dispatch_ready(limit=3) == 3
        assert [kind for _, kind in disp_three.dispatched] == [WorkKind.CLEANUP, WorkKind.CLEANUP, WorkKind.MERGE]

    # Independent persisted readback confirms all durable maintenance rows remain intact.
    async with AsyncSession(pg_engine) as verify_session:
        total = await verify_session.scalar(select(func.count()).select_from(operations))
        assert total == 4


async def test_parse_dispatch_service_bounded_fairness_deferred_and_fencing_postgres(pg_engine):
    now = datetime.now(UTC)
    today = date(2026, 12, 9)
    ready_pairs = sorted((uuid4(), uuid4()) for _ in range(3))
    deferred_tenant, deferred_account = uuid4(), uuid4()
    fenced_tenant, fenced_account = uuid4(), uuid4()
    completed_tenant, completed_account = uuid4(), uuid4()
    bindings: dict[UUID, MetricaBinding] = {}

    async with AsyncSession(pg_engine) as seed_session:
        run_repo = ParseRunRepository(seed_session)
        maint_storage = MaintenanceStorageRepository(seed_session)
        async with seed_session.begin():
            for idx, (tenant, account) in enumerate(ready_pairs):
                cid = f"700{idx}"
                bindings[tenant] = _binding(tenant, account, counter_id=cid)
                run_id = uuid4()
                assert await run_repo.create_run_with_tasks(
                    ParseRun(
                        id=run_id,
                        job_id=uuid4(),
                        equestrian_id=tenant,
                        binding_generation=1,
                        observed_cleanup_requested_seq=0,
                        date_mode=DateMode.EXPLICIT,
                    ),
                    [
                        ParseTask(
                            id=uuid4(),
                            run_id=run_id,
                            equestrian_id=tenant,
                            binding_generation=1,
                            observed_cleanup_requested_seq=0,
                            counter_id=cid,
                            yandex_account_id=account,
                            kind=ParseKind.PAGES,
                            date_from=today,
                            date_to=today,
                            sequence=0,
                            status=TaskStatus.QUEUED,
                            max_attempts=3,
                            next_attempt_at=now - timedelta(seconds=10),
                        )
                    ],
                )

            bindings[deferred_tenant] = _binding(deferred_tenant, deferred_account, counter_id="7010")
            def_run_id = uuid4()
            assert await run_repo.create_run_with_tasks(
                ParseRun(
                    id=def_run_id,
                    job_id=uuid4(),
                    equestrian_id=deferred_tenant,
                    binding_generation=1,
                    observed_cleanup_requested_seq=0,
                    date_mode=DateMode.EXPLICIT,
                ),
                [
                    ParseTask(
                        id=uuid4(),
                        run_id=def_run_id,
                        equestrian_id=deferred_tenant,
                        binding_generation=1,
                        observed_cleanup_requested_seq=0,
                        counter_id="7010",
                        yandex_account_id=deferred_account,
                        kind=ParseKind.PAGES,
                        date_from=today,
                        date_to=today,
                        sequence=0,
                        status=TaskStatus.QUEUED,
                        max_attempts=3,
                        next_attempt_at=now + timedelta(seconds=300),
                    )
                ],
            )

            bindings[fenced_tenant] = _binding(
                fenced_tenant,
                fenced_account,
                counter_id="7020",
                cleanup_requested_seq=1,
                cleanup_completed_seq=0,
            )
            fenced_run_id = uuid4()
            assert await run_repo.create_run_with_tasks(
                ParseRun(
                    id=fenced_run_id,
                    job_id=uuid4(),
                    equestrian_id=fenced_tenant,
                    binding_generation=1,
                    observed_cleanup_requested_seq=0,
                    date_mode=DateMode.EXPLICIT,
                ),
                [
                    ParseTask(
                        id=uuid4(),
                        run_id=fenced_run_id,
                        equestrian_id=fenced_tenant,
                        binding_generation=1,
                        observed_cleanup_requested_seq=0,
                        counter_id="7020",
                        yandex_account_id=fenced_account,
                        kind=ParseKind.PAGES,
                        date_from=today,
                        date_to=today,
                        sequence=0,
                        status=TaskStatus.QUEUED,
                        max_attempts=3,
                        next_attempt_at=now - timedelta(seconds=10),
                    )
                ],
            )
            await maint_storage.save_operation(
                fenced_tenant, uuid4(), kind=WorkKind.CLEANUP, cleanup_seq=1, binding_generation=1
            )

            bindings[completed_tenant] = _binding(completed_tenant, completed_account, counter_id="7030")
            comp_run_id, comp_task_id = uuid4(), uuid4()
            assert await run_repo.create_run_with_tasks(
                ParseRun(
                    id=comp_run_id,
                    job_id=uuid4(),
                    equestrian_id=completed_tenant,
                    binding_generation=1,
                    observed_cleanup_requested_seq=0,
                    date_mode=DateMode.EXPLICIT,
                ),
                [
                    ParseTask(
                        id=comp_task_id,
                        run_id=comp_run_id,
                        equestrian_id=completed_tenant,
                        binding_generation=1,
                        observed_cleanup_requested_seq=0,
                        counter_id="7030",
                        yandex_account_id=completed_account,
                        kind=ParseKind.PAGES,
                        date_from=today,
                        date_to=today,
                        sequence=0,
                        status=TaskStatus.QUEUED,
                        max_attempts=3,
                        next_attempt_at=now - timedelta(seconds=10),
                    )
                ],
            )
            await seed_session.execute(
                update(metrica_parse_tasks)
                .where(metrica_parse_tasks.c.id == comp_task_id)
                .values(status=TaskStatus.SUCCEEDED, finished_at=func.clock_timestamp())
            )

    cursor = DispatchCursor()
    seen: set[UUID] = set()
    async with AsyncSession(pg_engine) as run_session:
        service = ParseDispatchService(
            task_repository=ParseTaskRepository(run_session),
            transaction=run_session,
            yandex_client=_StaticYandexClient(bindings),
        )
        first = await service.collect_ready_accounts(limit=2, cursor=cursor)
        second = await service.collect_ready_accounts(limit=2, cursor=cursor)
        assert len(first) <= 2 and len(second) <= 2
        seen.update(first)
        seen.update(second)

    expected_ready = {account for _, account in ready_pairs}
    assert seen == expected_ready
    assert deferred_account not in seen
    assert fenced_account not in seen
    assert completed_account not in seen

    # Independent persisted readback confirms durable rows are preserved.
    async with AsyncSession(pg_engine) as verify_session:
        deferred_status = await verify_session.scalar(
            select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.equestrian_id == deferred_tenant)
        )
        completed_status = await verify_session.scalar(
            select(metrica_parse_tasks.c.status).where(metrica_parse_tasks.c.equestrian_id == completed_tenant)
        )
        ready_statuses = list(
            (
                await verify_session.execute(
                    select(metrica_parse_tasks.c.status).where(
                        metrica_parse_tasks.c.equestrian_id.in_([t for t, _ in ready_pairs])
                    )
                )
            ).scalars()
        )
        assert deferred_status == TaskStatus.QUEUED
        assert completed_status == TaskStatus.SUCCEEDED
        assert ready_statuses == [TaskStatus.QUEUED] * 3
