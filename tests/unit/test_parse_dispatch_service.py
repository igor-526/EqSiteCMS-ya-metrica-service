from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from core.exceptions.peer import PeerServiceException
from core.schemas.clients.yandex_service import BindingAccount, MetricaBinding, MetricaCounterBinding
from core.services.parse_dispatch_service import DispatchCursor, ParseDispatchService


@pytest.fixture
def env():
    events = []
    tenant, account = uuid4(), uuid4()
    active = False

    @asynccontextmanager
    async def begin():
        nonlocal active
        assert not active
        active = True
        events.append("begin")
        try:
            yield
        except BaseException:
            events.append("rollback")
            raise
        else:
            events.append("commit")
        finally:
            active = False

    binding = MetricaBinding(
        counter=MetricaCounterBinding(
            equestrian_id=tenant, counter_id="123", yandex_account=BindingAccount(id=account)
        ),
        binding_generation=2,
        cleanup_requested_seq=1,
        cleanup_completed_seq=1,
    )

    async def fetch(**kwargs):
        assert not active
        events.append("peer")
        return binding

    repo = Mock(
        reap_expired_leases=AsyncMock(),
        list_recovery_tenants=AsyncMock(return_value=[]),
        list_queued_tenants=AsyncMock(return_value=[tenant]),
        list_dispatchable_accounts=AsyncMock(return_value=[account]),
        claim=AsyncMock(return_value=None),
    )
    peer = Mock(get_metrica_binding=AsyncMock(side_effect=fetch))
    service = ParseDispatchService(task_repository=repo, transaction=Mock(begin=begin), yandex_client=peer)
    return SimpleNamespace(**locals())


async def test_dispatch_peer_outside_transaction_and_commit_before_signal(env):
    assert await env.service.collect_ready_accounts() == [env.account]
    assert env.events == ["begin", "commit", "begin", "commit", "peer", "begin", "commit"]
    env.repo.list_recovery_tenants.assert_awaited_once_with(limit=100, after_equestrian_id=None)
    env.repo.list_queued_tenants.assert_awaited_once_with(limit=100, after_equestrian_id=None, ready_only=True)
    env.repo.list_dispatchable_accounts.assert_awaited_once_with(
        equestrian_id=env.tenant,
        lifecycle=env.binding.lifecycle(),
        limit=100,
    )


async def test_claim_fetches_fresh_snapshot_even_after_dispatch(env):
    await env.service.collect_ready_accounts()
    env.binding.binding_generation = 3
    await env.service.claim_next_for_account(env.account, locked_by="worker", lease_seconds=60)
    assert env.peer.get_metrica_binding.await_count == 2
    env.repo.claim.assert_awaited_once_with(
        env.account,
        equestrian_id=env.tenant,
        lifecycle=env.binding.lifecycle(),
        locked_by="worker",
        lease_seconds=60,
    )


@pytest.mark.parametrize("claim", [False, True])
@pytest.mark.parametrize("status", [401, 403, 503, None])
async def test_peer_failure_fail_closed_without_claim_or_dispatch(env, claim, status):
    env.peer.get_metrica_binding.side_effect = PeerServiceException("yandex", status)
    if claim:
        assert await env.service.claim_next_for_account(env.account, locked_by="w", lease_seconds=1) is None
    else:
        assert await env.service.collect_ready_accounts() == []
    env.repo.claim.assert_not_awaited()
    env.repo.list_dispatchable_accounts.assert_not_awaited()


async def test_foreign_binding_rejected(env):
    env.binding.counter.equestrian_id = uuid4()
    assert await env.service.collect_ready_accounts() == []
    env.repo.list_dispatchable_accounts.assert_not_awaited()


async def test_unavailable_tenant_does_not_block_another(env):
    env.repo.list_queued_tenants.return_value = [uuid4(), env.tenant]
    env.peer.get_metrica_binding.side_effect = [PeerServiceException("yandex", 503), env.binding]
    assert await env.service.collect_ready_accounts() == [env.account]


async def test_reaper_failure_rolls_back_after_peer_snapshot(env):
    env.repo.list_recovery_tenants.return_value = [env.tenant]
    env.repo.reap_expired_leases.side_effect = RuntimeError()
    with pytest.raises(RuntimeError):
        await env.service.collect_ready_accounts()
    assert env.events == ["begin", "commit", "peer", "begin", "rollback"]


async def test_recovery_fetches_lifecycle_without_transaction(env):
    env.repo.list_recovery_tenants.return_value = [env.tenant]
    await env.service.collect_ready_accounts()
    env.repo.reap_expired_leases.assert_awaited_once_with(equestrian_id=env.tenant, lifecycle=env.binding.lifecycle())
    assert env.events[:5] == ["begin", "commit", "peer", "begin", "commit"]


async def test_recovery_peer_outage_does_not_requeue_expired_task(env):
    env.repo.list_recovery_tenants.return_value = [env.tenant]
    env.peer.get_metrica_binding.side_effect = PeerServiceException("yandex", 503)
    await env.service.collect_ready_accounts()
    env.repo.reap_expired_leases.assert_not_awaited()


@pytest.mark.parametrize("recovery", [False, True])
async def test_ownership_loss_after_peer_stops_discovery_or_recovery(env, recovery):
    if recovery:
        env.repo.list_recovery_tenants.return_value = [env.tenant]
    owned = True

    async def fetch(**kwargs):
        nonlocal owned
        owned = False
        return env.binding

    def check():
        if not owned:
            raise ConnectionError("ownership lost")

    env.peer.get_metrica_binding.side_effect = fetch
    with pytest.raises(ConnectionError, match="ownership lost"):
        await env.service.collect_ready_accounts(ensure_active=check)
    env.repo.reap_expired_leases.assert_not_awaited()
    env.repo.list_dispatchable_accounts.assert_not_awaited()


@pytest.mark.parametrize("limit", [0, -1, 1001])
async def test_collect_ready_accounts_rejects_invalid_limit(env, limit):
    with pytest.raises(ValueError, match="Invalid dispatch limit"):
        await env.service.collect_ready_accounts(limit=limit)


async def test_keyset_continuation_wraps_around_without_starvation(env):
    tenants = sorted(uuid4() for _ in range(5))
    accounts = {tenant: uuid4() for tenant in tenants}

    async def list_queued(*, limit, after_equestrian_id=None, ready_only=False):
        assert ready_only is True
        filtered = [t for t in tenants if after_equestrian_id is None or t > after_equestrian_id]
        return filtered[:limit]

    async def fetch(*, equestrian_id):
        return MetricaBinding(
            counter=MetricaCounterBinding(
                equestrian_id=equestrian_id,
                counter_id="123",
                yandex_account=BindingAccount(id=accounts[equestrian_id]),
            ),
            binding_generation=2,
            cleanup_requested_seq=1,
            cleanup_completed_seq=1,
        )

    async def list_accounts(*, equestrian_id, lifecycle, limit):
        assert 1 <= limit <= 2
        return [accounts[equestrian_id]]

    env.repo.list_queued_tenants.side_effect = list_queued
    env.peer.get_metrica_binding.side_effect = fetch
    env.repo.list_dispatchable_accounts.side_effect = list_accounts

    cursor = DispatchCursor()
    batch1 = await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    batch2 = await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    batch3 = await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    assert set(batch1) == {accounts[tenants[0]], accounts[tenants[1]]}
    assert set(batch2) == {accounts[tenants[2]], accounts[tenants[3]]}
    assert set(batch3) == {accounts[tenants[4]], accounts[tenants[0]]}
    assert len(batch1) == len(batch2) == len(batch3) == 2


async def test_blocked_and_unavailable_tenants_do_not_starve_later_tenants(env):
    tenants = sorted(uuid4() for _ in range(4))
    accounts = {tenant: uuid4() for tenant in tenants}

    async def list_queued(*, limit, after_equestrian_id=None, ready_only=False):
        filtered = [t for t in tenants if after_equestrian_id is None or t > after_equestrian_id]
        return filtered[:limit]

    async def fetch(*, equestrian_id):
        if equestrian_id == tenants[0]:
            raise PeerServiceException("yandex", 503)
        return MetricaBinding(
            counter=MetricaCounterBinding(
                equestrian_id=equestrian_id,
                counter_id="123",
                yandex_account=BindingAccount(id=accounts[equestrian_id]),
            ),
            binding_generation=2,
            cleanup_requested_seq=1,
            cleanup_completed_seq=1,
        )

    async def list_accounts(*, equestrian_id, lifecycle, limit):
        if equestrian_id == tenants[1]:
            return []  # maintenance-blocked tenant
        return [accounts[equestrian_id]]

    env.repo.list_queued_tenants.side_effect = list_queued
    env.peer.get_metrica_binding.side_effect = fetch
    env.repo.list_dispatchable_accounts.side_effect = list_accounts

    cursor = DispatchCursor()
    assert await env.service.collect_ready_accounts(limit=2, cursor=cursor) == []
    assert cursor.queued_after == tenants[1]
    batch2 = await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    assert set(batch2) == {accounts[tenants[2]], accounts[tenants[3]]}


async def test_account_limit_stops_early_and_preserves_continuation_cursor(env):
    tenants = sorted(uuid4() for _ in range(3))
    first_accounts = [uuid4(), uuid4()]
    env.repo.list_queued_tenants.return_value = tenants[:2]
    env.peer.get_metrica_binding.side_effect = lambda *, equestrian_id: MetricaBinding(
        counter=MetricaCounterBinding(
            equestrian_id=equestrian_id,
            counter_id="123",
            yandex_account=BindingAccount(id=first_accounts[0]),
        ),
        binding_generation=2,
        cleanup_requested_seq=1,
        cleanup_completed_seq=1,
    )
    env.repo.list_dispatchable_accounts.return_value = first_accounts
    cursor = DispatchCursor()
    result = await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    assert result == sorted(first_accounts)
    assert env.peer.get_metrica_binding.await_count == 1
    assert cursor.queued_after == tenants[0]


async def test_recovery_keyset_continuation_advances_past_unavailable_tenants(env):
    recovery = sorted(uuid4() for _ in range(4))
    reaped = []

    async def list_recovery(*, limit, after_equestrian_id=None):
        filtered = [t for t in recovery if after_equestrian_id is None or t > after_equestrian_id]
        return filtered[:limit]

    async def fetch(*, equestrian_id):
        if equestrian_id in recovery[:2]:
            raise PeerServiceException("yandex", 503)
        return MetricaBinding(
            counter=MetricaCounterBinding(
                equestrian_id=equestrian_id, counter_id="123", yandex_account=BindingAccount(id=uuid4())
            ),
            binding_generation=2,
            cleanup_requested_seq=1,
            cleanup_completed_seq=1,
        )

    async def reap(*, equestrian_id, lifecycle):
        reaped.append(equestrian_id)
        return 1

    env.repo.list_recovery_tenants.side_effect = list_recovery
    env.repo.list_queued_tenants.return_value = []
    env.peer.get_metrica_binding.side_effect = fetch
    env.repo.reap_expired_leases.side_effect = reap

    cursor = DispatchCursor()
    await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    assert reaped == [] and cursor.recovery_after == recovery[1]
    await env.service.collect_ready_accounts(limit=2, cursor=cursor)
    assert reaped == recovery[2:]


async def test_wraparound_ignores_already_seen_or_post_cursor_tenants(env):
    t1, t2, t3 = sorted(uuid4() for _ in range(3))
    account = uuid4()
    env.repo.list_queued_tenants.side_effect = [[t3], [t3]]
    env.peer.get_metrica_binding.side_effect = None
    env.peer.get_metrica_binding.return_value = MetricaBinding(
        counter=MetricaCounterBinding(equestrian_id=t3, counter_id="123", yandex_account=BindingAccount(id=account)),
        binding_generation=2,
        cleanup_requested_seq=1,
        cleanup_completed_seq=1,
    )
    env.repo.list_dispatchable_accounts.return_value = [account]
    cursor = DispatchCursor(queued_after=t2)
    assert await env.service.collect_ready_accounts(limit=2, cursor=cursor) == [account]
    assert cursor.queued_after is None
