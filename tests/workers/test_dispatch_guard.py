import asyncio
import json
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from workers.dispatch_guard import (
    DispatchGuard,
    DispatchLease,
    DispatchOwnershipLost,
    periodic_dispatch_guard,
    run_periodic_dispatch,
)
from workers.tasks import metrica_maintenance, metrica_parse


def test_guard_uses_unique_tokens_and_finally_compare_delete():
    store = MagicMock()
    store.set.return_value = True
    guard = DispatchGuard(store, "owned-key", ttl_seconds=2)
    with pytest.raises(ValueError, match="work failed"), guard.hold() as acquired:
        assert acquired
        raise ValueError("work failed")
    first_token = store.set.call_args.args[1]
    assert store.set.call_args.kwargs == {"nx": True, "px": 2000}
    script, count, key, token = store.eval.call_args.args
    assert "redis.call('get', KEYS[1]) == ARGV[1]" in script
    assert (count, key, token) == (1, "owned-key", first_token)
    with guard.hold() as acquired:
        assert acquired
    assert store.set.call_args.args[1] != first_token


def test_busy_guard_never_releases_another_owner():
    store = MagicMock()
    store.set.return_value = None
    with DispatchGuard(store, "owned-key").hold() as acquired:
        assert not acquired
    store.eval.assert_not_called()


@pytest.mark.parametrize("ttl", [0, -1, 301, float("nan"), float("inf")])
def test_invalid_ttl_is_refused(ttl):
    with pytest.raises(ValueError):
        DispatchGuard(MagicMock(), "owned-key", ttl_seconds=ttl)


@pytest.mark.parametrize("phase", ["set", "eval"])
def test_redis_failures_propagate_not_silent_success(phase):
    store = MagicMock()
    store.set.return_value = True
    getattr(store, phase).side_effect = ConnectionError("offline")
    with pytest.raises(ConnectionError), DispatchGuard(store, "owned-key").hold():
        pass


@pytest.mark.parametrize(
    "module,kind",
    [
        (metrica_parse, "dispatch_ready"),
        (metrica_maintenance, "dispatch_maintenance"),
        (metrica_maintenance, "replay_intents"),
    ],
)
def test_duplicate_periodic_task_does_not_open_db_or_dispatch(monkeypatch, module, kind):
    async def busy(app, selected, operation):
        assert selected == kind
        return False

    graph = MagicMock(side_effect=AssertionError("must not create graph"))
    monkeypatch.setattr(module, "run_periodic_dispatch", busy)
    monkeypatch.setattr(module, "create_parse_services", graph)
    if module is metrica_maintenance:
        monkeypatch.setattr(module.settings, "maintenance_runtime_enabled", True)
    getattr(module, kind).run()
    graph.assert_not_called()


def test_guard_reuses_broker_connection_pool_and_explicit_prefix(monkeypatch):
    app = MagicMock()
    app.conf.broker_transport_options = {"global_keyprefix": "diagnostic:"}
    channel = app.connection_for_write.return_value.__enter__.return_value.channel.return_value.__enter__.return_value
    store = MagicMock()
    constructor = MagicMock()
    client_context = MagicMock()
    client_context.__enter__.return_value = store
    constructor.return_value = client_context
    monkeypatch.setattr("workers.dispatch_guard.Redis", constructor)
    with periodic_dispatch_guard(app, "dispatch_ready") as acquired:
        assert acquired
    constructor.assert_called_once_with(connection_pool=channel.client.connection_pool)
    assert store.set.call_args.args[0] == "diagnostic:ya-metrica:dispatch-guard:dispatch_ready"
    assert store.eval.call_args.args[2] == store.set.call_args.args[0]


def test_unknown_guard_kind_refused_before_connection():
    app = MagicMock()
    with pytest.raises(ValueError), periodic_dispatch_guard(app, "process_account"):
        pass
    app.connection_for_write.assert_not_called()


async def test_busy_run_does_not_construct_work():
    store = MagicMock()
    store.set.return_value = None
    operation = MagicMock()
    assert not await DispatchGuard(store, "owned-key").run(operation)
    operation.assert_not_called()
    store.eval.assert_not_called()


async def test_long_pass_renews_with_owner_token_and_keeps_single_owner(monkeypatch):
    now = [0.0]
    monkeypatch.setattr("workers.dispatch_guard.monotonic", lambda: now[0])
    store = MagicMock()
    store.eval.return_value = 1
    guard = DispatchGuard(store, "owned-key", ttl_seconds=0.1)
    ticks = asyncio.Queue()
    renewed = asyncio.Queue()
    finish = asyncio.Event()
    started = asyncio.Event()

    async def maintain(lease):
        while True:
            await ticks.get()
            await lease.renew()
            renewed.put_nowait(True)

    monkeypatch.setattr(DispatchLease, "maintain", maintain)

    async def work(check):
        check()
        started.set()
        await finish.wait()
        check()

    task = asyncio.create_task(guard.run(work))
    await started.wait()
    for _ in range(8):
        now[0] += 0.04
        ticks.put_nowait(True)
        await asyncio.wait_for(renewed.get(), 1)
    assert now[0] > 3 * 0.1
    token = store.set.call_args.args[1]
    assert store.eval.call_count == 8
    for call in store.eval.call_args_list:
        assert "pexpire" in call.args[0]
        assert call.args[1:] == (1, "owned-key", token, "100")
    finish.set()
    assert await task
    assert "del" in store.eval.call_args.args[0]


@pytest.mark.parametrize("failure", [0, ConnectionError("secret credential")])
async def test_ownership_loss_cancels_and_joins_work_before_release(monkeypatch, failure):
    store = MagicMock()
    ready = asyncio.Event()
    stopped = asyncio.Event()

    def evaluate(script, *_args):
        if "pexpire" in script:
            if isinstance(failure, Exception):
                raise failure
            return failure
        assert stopped.is_set()
        return 0

    store.eval.side_effect = evaluate

    async def maintain(lease):
        await ready.wait()
        await lease.renew()

    monkeypatch.setattr(DispatchLease, "maintain", maintain)

    async def work(check):
        check()
        ready.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    with pytest.raises(DispatchOwnershipLost, match="^Periodic dispatch ownership lost$"):
        await asyncio.wait_for(DispatchGuard(store, "owned-key").run(work), 1)
    assert stopped.is_set()


async def test_parent_cancellation_joins_work_and_releases():
    store = MagicMock()
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def work(check):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    task = asyncio.create_task(DispatchGuard(store, "owned-key").run(work))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped.is_set()
    assert store.eval.call_count == 1 and "del" in store.eval.call_args.args[0]


@pytest.mark.parametrize("elapsed", [0.1, 0.2])
async def test_expired_deadline_never_renews_or_resumes_work(monkeypatch, elapsed):
    now = [0.0]
    monkeypatch.setattr("workers.dispatch_guard.monotonic", lambda: now[0])
    store = MagicMock()
    with DispatchGuard(store, "owned-key", ttl_seconds=0.1)._lease() as lease:
        assert lease is not None
        now[0] = elapsed
        with pytest.raises(DispatchOwnershipLost):
            lease.check()
        with pytest.raises(DispatchOwnershipLost):
            await lease.renew()
        store.eval.assert_not_called()


async def test_late_renewal_reply_is_not_proof_of_uninterrupted_ownership(monkeypatch):
    now = [0.0]
    monkeypatch.setattr("workers.dispatch_guard.monotonic", lambda: now[0])
    store = MagicMock()

    def evaluate(*_args):
        now[0] = 0.2
        return 1

    store.eval.side_effect = evaluate
    with DispatchGuard(store, "owned-key", ttl_seconds=0.1)._lease() as lease:
        assert lease is not None
        with pytest.raises(DispatchOwnershipLost):
            await lease.renew()
        with pytest.raises(DispatchOwnershipLost):
            lease.check()


async def test_work_error_joins_heartbeat_and_releases():
    store = MagicMock()
    operation = AsyncMock(side_effect=ValueError("work failed"))
    with pytest.raises(ValueError, match="work failed"):
        await DispatchGuard(store, "owned-key").run(operation)
    assert store.eval.call_count == 1


def test_ownership_loss_is_runtime_error_not_connection_error():
    assert issubclass(DispatchOwnershipLost, RuntimeError)
    assert not issubclass(DispatchOwnershipLost, ConnectionError)


async def test_release_error_after_ownership_loss_does_not_mask_or_leak_secret(monkeypatch):
    store = MagicMock()
    ready = asyncio.Event()
    store.eval.side_effect = ConnectionError("secret-redis-password")

    async def maintain(lease):
        await ready.wait()
        await lease.renew()

    monkeypatch.setattr(DispatchLease, "maintain", maintain)

    async def work(lease):
        ready.set()
        await asyncio.Event().wait()

    with pytest.raises(DispatchOwnershipLost, match="^Periodic dispatch ownership lost$"):
        await asyncio.wait_for(DispatchGuard(store, "owned-key").run(work), 1)


@pytest.mark.parametrize("raw", [None, b"", b"not-json", b"[]", json.dumps({"queued_after": "bad"}).encode()])
async def test_load_cursor_handles_missing_or_corrupt_value(raw):
    store = MagicMock()
    store.get.return_value = raw
    with DispatchGuard(store, "owned-key")._lease() as lease:
        assert lease is not None
        assert await lease.load_cursor() == (None, None)
    store.get.assert_called_once_with("owned-key:cursor")


async def test_cursor_load_and_owner_fenced_save_and_clear():
    store = MagicMock()
    recovery_id, queued_id = uuid4(), uuid4()
    store.get.return_value = json.dumps({"recovery_after": str(recovery_id), "queued_after": str(queued_id)}).encode()
    store.eval.return_value = 1
    with DispatchGuard(store, "owned-key")._lease() as lease:
        assert lease is not None
        assert await lease.load_cursor() == (recovery_id, queued_id)
        await lease.save_cursor(recovery_after=recovery_id, queued_after=queued_id, ttl_seconds=600)
        await lease.save_cursor(recovery_after=None, queued_after=None)
    token = store.set.call_args.args[1]
    save_call = store.eval.call_args_list[0].args
    assert "redis.call('get', KEYS[1]) == ARGV[1]" in save_call[0]
    assert save_call[1:5] == (2, "owned-key", "owned-key:cursor", token)
    assert json.loads(save_call[5]) == {"recovery_after": str(recovery_id), "queued_after": str(queued_id)}
    assert save_call[6] == "600"
    clear_call = store.eval.call_args_list[1].args
    assert clear_call[1:6] == (2, "owned-key", "owned-key:cursor", token, "")


@pytest.mark.parametrize("result", [0, ConnectionError("offline")])
async def test_save_cursor_rejects_lost_ownership(result):
    store = MagicMock()
    store.eval.side_effect = [result, 0]
    with DispatchGuard(store, "owned-key")._lease() as lease:
        assert lease is not None
        with pytest.raises(DispatchOwnershipLost):
            await lease.save_cursor(recovery_after=None, queued_after=uuid4())
        with pytest.raises(DispatchOwnershipLost):
            lease.check()


@pytest.mark.parametrize("ttl", [0, 86401])
async def test_save_cursor_rejects_invalid_ttl(ttl):
    store = MagicMock()
    with DispatchGuard(store, "owned-key")._lease() as lease:
        assert lease is not None
        with pytest.raises(ValueError):
            await lease.save_cursor(recovery_after=None, queued_after=None, ttl_seconds=ttl)


async def test_load_cursor_redis_error_marks_ownership_lost():
    store = MagicMock()
    store.get.side_effect = ConnectionError("secret-redis-password")
    with DispatchGuard(store, "owned-key")._lease() as lease:
        assert lease is not None
        with pytest.raises(DispatchOwnershipLost, match="^Periodic dispatch ownership lost$"):
            await lease.load_cursor()
        with pytest.raises(DispatchOwnershipLost):
            lease.check()


async def test_run_periodic_dispatch_and_real_maintain_loop(monkeypatch):
    app = MagicMock()
    app.conf.broker_transport_options = {"global_keyprefix": "diagnostic:"}
    store = MagicMock()
    store.set.return_value = True
    store.eval.return_value = 1
    client_context = MagicMock()
    client_context.__enter__.return_value = store
    monkeypatch.setattr("workers.dispatch_guard.Redis", MagicMock(return_value=client_context))
    renewed = asyncio.Event()
    original_sleep = asyncio.sleep

    async def fast_sleep(_delay):
        await original_sleep(0)
        renewed.set()

    monkeypatch.setattr("workers.dispatch_guard.asyncio.sleep", fast_sleep)

    async def operation(lease):
        await asyncio.wait_for(renewed.wait(), 1)
        await original_sleep(0)
        lease()

    assert await run_periodic_dispatch(app, "dispatch_ready", operation)
    assert any("pexpire" in call.args[0] for call in store.eval.call_args_list)
    assert "del" in store.eval.call_args_list[-1].args[0]
