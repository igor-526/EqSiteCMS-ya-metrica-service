import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import UUID

from core.entities import ParseTask
from core.entities.metrica_maintenance import BindingLifecycle
from core.exceptions.peer import PeerServiceException
from core.protocols.clients.yandex_service import YandexServiceClientProtocol
from core.protocols.repositories.metrica_parse import ParseTaskRepositoryProtocol
from core.services.parse_enqueue_service import ParseTransactionProtocol

logger = logging.getLogger(__name__)


@dataclass
class DispatchCursor:
    recovery_after: UUID | None = None
    queued_after: UUID | None = None


class ParseDispatchService:
    def __init__(
        self,
        *,
        task_repository: ParseTaskRepositoryProtocol,
        transaction: ParseTransactionProtocol,
        yandex_client: YandexServiceClientProtocol,
    ) -> None:
        self._tasks = task_repository
        self._transaction = transaction
        self._yandex = yandex_client

    async def lifecycle_for_tenant(self, tenant: UUID) -> BindingLifecycle | None:
        # Never hold a DB transaction/advisory lock during peer HTTP.
        try:
            binding = await self._yandex.get_metrica_binding(equestrian_id=tenant)
        except PeerServiceException:
            logger.warning("Parse lifecycle unavailable: equestrian_id=%s", tenant)
            return None
        if binding.counter is not None and binding.counter.equestrian_id != tenant:
            logger.warning("Parse lifecycle identity mismatch: equestrian_id=%s", tenant)
            return None
        return binding.lifecycle()

    async def _sample_tenants(
        self,
        fetch: Callable[[int, UUID | None], Awaitable[list[UUID]]],
        *,
        limit: int,
        after: UUID | None,
        ensure_active: Callable[[], None],
    ) -> tuple[list[UUID], UUID | None]:
        ensure_active()
        async with self._transaction.begin():
            first = list(await fetch(limit, after))[:limit]
        tenants = list(first)
        if after is not None and len(tenants) < limit:
            remaining = limit - len(tenants)
            ensure_active()
            async with self._transaction.begin():
                wrapped = list(await fetch(remaining, None))[:remaining]
            seen = set(tenants)
            for tenant in wrapped:
                if tenant not in seen and tenant <= after:
                    tenants.append(tenant)
                    seen.add(tenant)
            next_after = wrapped[-1] if wrapped and wrapped[-1] <= after and len(wrapped) == remaining else None
            return tenants, next_after
        next_after = tenants[-1] if len(tenants) == limit else None
        return tenants, next_after

    async def collect_ready_accounts(
        self,
        *,
        limit: int = 100,
        ensure_active: Callable[[], None] = lambda: None,
        cursor: DispatchCursor | None = None,
    ) -> list[UUID]:
        if not 1 <= limit <= 1000:
            raise ValueError("Invalid dispatch limit")
        state = cursor if cursor is not None else DispatchCursor()
        recovery_tenants, recovery_next = await self._sample_tenants(
            lambda batch_limit, after: self._tasks.list_recovery_tenants(limit=batch_limit, after_equestrian_id=after),
            limit=limit,
            after=state.recovery_after,
            ensure_active=ensure_active,
        )
        for tenant in recovery_tenants:
            ensure_active()
            lifecycle = await self.lifecycle_for_tenant(tenant)
            if lifecycle is None:
                continue  # fail closed; never recover using invented lifecycle
            ensure_active()
            async with self._transaction.begin():
                await self._tasks.reap_expired_leases(equestrian_id=tenant, lifecycle=lifecycle)
        state.recovery_after = recovery_next
        tenants, queued_next = await self._sample_tenants(
            lambda batch_limit, after: self._tasks.list_queued_tenants(
                limit=batch_limit, after_equestrian_id=after, ready_only=True
            ),
            limit=limit,
            after=state.queued_after,
            ensure_active=ensure_active,
        )
        accounts: set[UUID] = set()
        stopped_at: UUID | None = None
        for index, tenant in enumerate(tenants):
            remaining = limit - len(accounts)
            ensure_active()
            lifecycle = await self.lifecycle_for_tenant(tenant)
            if lifecycle is None:
                continue
            ensure_active()
            async with self._transaction.begin():
                found = await self._tasks.list_dispatchable_accounts(
                    equestrian_id=tenant,
                    lifecycle=lifecycle,
                    limit=remaining,
                )
            for account in found[:remaining]:
                accounts.add(account)
            if len(accounts) >= limit and index + 1 < len(tenants):
                stopped_at = tenant
                break
        state.queued_after = stopped_at if stopped_at is not None else queued_next
        return sorted(accounts)

    async def claim_next_for_account(
        self,
        account_id: UUID,
        *,
        locked_by: str,
        lease_seconds: int,
    ) -> ParseTask | None:
        async with self._transaction.begin():
            tenants = await self._tasks.list_queued_tenants(account_id)
        for tenant in tenants:
            lifecycle = await self.lifecycle_for_tenant(tenant)
            if lifecycle is None:
                continue
            async with self._transaction.begin():
                task = await self._tasks.claim(
                    account_id,
                    equestrian_id=tenant,
                    lifecycle=lifecycle,
                    locked_by=locked_by,
                    lease_seconds=lease_seconds,
                )
            if task is not None:
                return task
        return None
