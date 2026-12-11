import asyncio
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from settings import CelerySettings

from .redis_recovery import Relay, cleanup, diagnostic_app, local_redis_url


@pytest.mark.parametrize(
    "raw,database",
    [
        ("redis://secret@external.invalid:6379/5", 5),
        ("redis://secret@127.0.0.1:6379/4", 5),
        ("redis://secret@eqsitecms-redis:6378/5", 5),
        ("redis://secret@eqsitecms-redis:6379/5?db=1", 5),
        ("rediss://secret@eqsitecms-redis:6379/5", 5),
        ("not-a-url-secret", 6),
    ],
)
def test_remote_wrong_db_and_malformed_targets_refused_without_secrets(raw, database):
    with pytest.raises(ValueError) as failure:
        local_redis_url(raw, database)
    assert "secret" not in str(failure.value)
    assert "redis://" not in str(failure.value)


def test_alias_is_mapped_only_to_current_published_redis():
    assert local_redis_url("redis://:encoded%40password@eqsitecms-redis:6379/5", 5) == (
        "redis://:encoded%40password@127.0.0.1:6379/5"
    )


def test_diagnostic_registry_route_and_idempotent_receipt_have_no_business_calls():
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    app = diagnostic_app(
        CelerySettings(_env_file=None, REDIS_PASSWORD="test-only"), namespace, "redis://:test-only@127.0.0.1:6379/5"
    )
    try:
        app.loader.import_default_modules()
        assert not any(name.startswith("metrica.") for name in app.tasks)
        assert [queue.name for queue in app.conf.task_queues] == ["runtime_probe"]
        assert app.conf.beat_schedule == {} and not app.conf.worker_enable_remote_control
        assert app.conf.broker_transport_options["global_keyprefix"] == namespace
        task = app.tasks["runtime.redis_probe"]
        with patch("tests.runtime.diagnostic_task.Redis.from_url") as constructor:
            token = uuid4().hex
            task.run(token)
            task.run(token)
            client = constructor.return_value.__enter__.return_value
            assert client.set.call_count == 2
            client.set.assert_called_with(f"{namespace}receipt:{token}", "executed", nx=True, ex=300)
            with pytest.raises(ValueError):
                task.run("foreign:key")
            assert client.set.call_count == 2
    finally:
        app.close()


async def test_cleanup_only_own_prefix_and_limit():
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    client = AsyncMock()

    async def keys(**kwargs):
        assert kwargs == {"match": f"{namespace}*", "count": 100}
        for suffix in ("receipt:1", "runtime_probe"):
            yield (namespace + suffix).encode()

    client.scan_iter = keys
    assert await cleanup(client, namespace) == 2
    client.delete.assert_awaited_once_with((namespace + "receipt:1").encode(), (namespace + "runtime_probe").encode())
    with pytest.raises(ValueError):
        await cleanup(client, "ya_metrica")

    async def excessive(**kwargs):
        for index in range(101):
            yield f"{namespace}{index}".encode()

    client.delete.reset_mock()
    client.scan_iter = excessive
    with pytest.raises(RuntimeError, match="100 keys"):
        await cleanup(client, namespace)
    client.delete.assert_not_awaited()


@pytest.mark.parametrize("mode", ["disconnect", "half-open"])
async def test_relay_faults_only_existing_sockets_and_closes_on_failure(mode):
    async def echo(reader, writer):
        try:
            while data := await reader.read(1024):
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()

    async with await asyncio.start_server(echo, "127.0.0.1", 0) as upstream:
        relay = Relay(port=upstream.sockets[0].getsockname()[1])
        async with await asyncio.start_server(relay.handle, "127.0.0.1", 0) as server:
            reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
            second_writer = None
            try:
                writer.write(b"warmup")
                assert await asyncio.wait_for(reader.readexactly(6), 2) == b"warmup"
                assert relay.fault(mode) == 1
                if mode == "disconnect":
                    assert await asyncio.wait_for(reader.read(1), 2) == b""
                else:
                    writer.write(b"lost")
                    await writer.drain()
                    with pytest.raises(TimeoutError):
                        await asyncio.wait_for(reader.read(1), 0.1)
                    assert relay.dropped_bytes == 4
                second_reader, second_writer = await asyncio.open_connection(
                    "127.0.0.1", server.sockets[0].getsockname()[1]
                )
                second_writer.write(b"new-pong")
                assert await asyncio.wait_for(second_reader.readexactly(8), 2) == b"new-pong"
                relay.restore()
                if mode == "half-open":
                    writer.write(b"restored")
                    assert await asyncio.wait_for(reader.readexactly(8), 2) == b"restored"
            finally:
                writer.close()
                if second_writer:
                    second_writer.close()
                await relay.close()
            assert not relay.tasks and not relay.pairs
