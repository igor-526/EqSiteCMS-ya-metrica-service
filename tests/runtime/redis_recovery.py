"""Bounded fault injection into diagnostic sockets, never canonical consumers."""

import argparse
import asyncio
import hashlib
import importlib.metadata
import json
import math
import multiprocessing
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from celery.signals import worker_ready  # type: ignore[import-untyped]
from dotenv import dotenv_values
from kombu import Queue  # type: ignore[import-untyped]
from redis import Redis as SyncRedis
from redis.asyncio import Redis

SERVICE_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SERVICE_ROOT / "src"))
sys.path.insert(0, str(SERVICE_ROOT))

from settings import CelerySettings  # noqa: E402
from tests.runtime.diagnostic_task import register_diagnostic_task, validate_namespace  # noqa: E402
from workers.app_factory import create_celery_app  # noqa: E402


def local_redis_url(raw: str, database: int) -> str:
    try:
        parsed = urlsplit(raw)
        if not all(
            (
                parsed.scheme == "redis",
                parsed.hostname in {"eqsitecms-redis", "localhost", "127.0.0.1"},
                parsed.port == 6379,
                parsed.path == f"/{database}",
                not parsed.query,
                not parsed.fragment,
            )
        ):
            raise ValueError
        credentials = parsed.netloc.rsplit("@", 1)[0] + "@" if "@" in parsed.netloc else ""
        return urlunsplit(parsed._replace(netloc=f"{credentials}127.0.0.1:6379"))
    except ValueError:
        raise ValueError("blocked: not the existing local Redis target") from None


def diagnostic_app(settings: CelerySettings, namespace: str, receipt_url: str):
    validate_namespace(namespace)
    app = create_celery_app(settings, 30, task_packages=())
    for name in tuple(app.tasks):
        if not name.startswith("celery."):
            app.tasks.pop(name)
    app.conf.update(
        task_queues=(Queue("runtime_probe"),),
        task_routes={"runtime.redis_probe": {"queue": "runtime_probe"}},
        task_default_queue="runtime_probe",
        beat_schedule={},
        worker_enable_remote_control=False,
        broker_transport_options={**app.conf.broker_transport_options, "global_keyprefix": namespace},
        result_backend_transport_options={**app.conf.result_backend_transport_options, "global_keyprefix": namespace},
    )
    register_diagnostic_task(app, namespace, receipt_url)
    return app


def worker_main(values: dict, namespace: str, receipt_url: str, pool: str = "solo") -> None:
    with open(os.devnull, "w") as sink:
        os.dup2(sink.fileno(), 1)
        os.dup2(sink.fileno(), 2)
        app = diagnostic_app(CelerySettings(**{"_env_file": None, **values}), namespace, receipt_url)

        def record_runtime(sender, **kwargs):
            with SyncRedis.from_url(receipt_url, socket_timeout=3, socket_connect_timeout=3) as client:
                client.set(
                    f"{namespace}runtime", json.dumps({"eventLoop": sender.hub is not None, "pool": pool}), ex=300
                )

        worker_ready.connect(record_runtime, weak=False)
        try:
            app.worker_main(
                [
                    "worker",
                    f"--pool={pool}",
                    "--concurrency=1",
                    "-Q",
                    "runtime_probe",
                    "--loglevel=ERROR",
                    "--without-heartbeat",
                    "--without-gossip",
                    "--without-mingle",
                ]
            )
        finally:
            worker_ready.disconnect(record_runtime)
            app.close()


@dataclass(eq=False)
class SocketPair:
    downstream: asyncio.StreamWriter
    upstream: asyncio.StreamWriter
    blackhole: bool = False

    def close(self) -> None:
        self.downstream.close()
        self.upstream.close()


class Relay:
    def __init__(self, host: str = "127.0.0.1", port: int = 6379):
        self.host, self.port = host, port
        self.pairs: set[SocketPair] = set()
        self.tasks: set[asyncio.Task] = set()
        self.dropped_bytes = 0
        self.accepted = 0

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        current = asyncio.current_task()
        assert current is not None
        self.tasks.add(current)
        pair = None
        try:
            upstream_reader, upstream_writer = await asyncio.wait_for(asyncio.open_connection(self.host, self.port), 3)
            pair = SocketPair(writer, upstream_writer)
            self.pairs.add(pair)
            self.accepted += 1

            async def pump(source: asyncio.StreamReader, target: asyncio.StreamWriter) -> None:
                while chunk := await source.read(65536):
                    if pair.blackhole:
                        self.dropped_bytes += len(chunk)
                    else:
                        target.write(chunk)
                        await target.drain()

            async with asyncio.TaskGroup() as group:
                group.create_task(pump(reader, upstream_writer))
                group.create_task(pump(upstream_reader, writer))
        except OSError, TimeoutError, ExceptionGroup:
            pass
        finally:
            if pair:
                pair.close()
                self.pairs.discard(pair)
            writer.close()
            self.tasks.discard(current)

    def fault(self, mode: str) -> int:
        if mode not in {"disconnect", "half-open"}:
            raise ValueError("unknown fault")
        count = len(self.pairs)
        if not count:
            raise RuntimeError("blocked: no diagnostic sockets")
        for pair in tuple(self.pairs):
            if mode == "disconnect":
                pair.close()
            else:
                pair.blackhole = True
        return count

    def restore(self) -> None:
        for pair in self.pairs:
            pair.blackhole = False

    async def close(self) -> None:
        for task in tuple(self.tasks):
            task.cancel()
        if self.tasks:
            await asyncio.gather(*tuple(self.tasks), return_exceptions=True)


async def cleanup(client: Redis, namespace: str) -> int:
    validate_namespace(namespace)
    async with asyncio.timeout(5):
        keys = [key async for key in client.scan_iter(match=f"{namespace}*", count=100)]
        if len(keys) > 100:
            raise RuntimeError("blocked: diagnostic cleanup exceeds 100 keys")
        if keys:
            await client.delete(*keys)
        return len(keys)


async def wait_receipt(client: Redis, namespace: str, token: str, budget_seconds: float) -> None:
    async with asyncio.timeout(budget_seconds):
        for _attempt in range(math.ceil(budget_seconds * 10)):
            if await client.exists(f"{namespace}receipt:{token}"):
                return
            await asyncio.sleep(0.1)
    raise TimeoutError("diagnostic receipt deadline exceeded")


async def scenario(
    settings: CelerySettings, mode: str, fault_seconds: float, budget: float, record, pool="solo"
) -> dict:
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    broker_url = local_redis_url(settings.celery_app_broker, 5)
    backend_url = local_redis_url(settings.celery_app_backend, 6)
    relay = Relay()
    worker = None
    producer = None
    result: dict[str, object] = {
        "scenarioId": "RC-01" if mode == "disconnect" else "RC-02",
        "route": namespace + "runtime_probe",
    }
    async with Redis.from_url(broker_url, socket_timeout=3, socket_connect_timeout=3) as client:
        async with await asyncio.start_server(relay.handle, "127.0.0.1", 0) as server:
            try:
                assert await client.ping()
                port = server.sockets[0].getsockname()[1]
                parsed = urlsplit(broker_url)
                credentials = parsed.netloc.rsplit("@", 1)[0]
                worker_url = urlunsplit(parsed._replace(netloc=f"{credentials}@127.0.0.1:{port}"))
                values = settings.model_dump()
                values.update(celery_app_broker=worker_url, celery_app_backend=backend_url)
                worker = multiprocessing.get_context("spawn").Process(
                    target=worker_main, args=(values, namespace, broker_url, pool)
                )
                producer_settings = settings.model_copy(
                    update={"celery_app_broker": broker_url, "celery_app_backend": backend_url}
                )
                producer = diagnostic_app(producer_settings, namespace, broker_url)
                worker.start()
                warmup = uuid4().hex
                await asyncio.to_thread(producer.send_task, "runtime.redis_probe", args=[warmup])
                await wait_receipt(client, namespace, warmup, 30)
                runtime = await client.get(f"{namespace}runtime")
                if runtime is None:
                    raise RuntimeError("blocked: diagnostic worker runtime was not observed")
                result.update(json.loads(runtime))
                await asyncio.sleep(1)
                record(
                    {
                        **result,
                        "phase": "before-fault",
                        "initial": "warmup receipt present; canonical untouched",
                        "expected": "diagnostic receipt within 120s after restore",
                        "consequences": "diagnostic sockets only; own prefix cleanup; no DB/provider effects",
                        "fault": mode,
                        "sockets": len(relay.pairs),
                    }
                )
                result["faultedSockets"] = relay.fault(mode)
                token = uuid4().hex
                await asyncio.to_thread(producer.send_task, "runtime.redis_probe", args=[token])
                await asyncio.sleep(fault_seconds)
                result["newClientPongDuringFault"] = bool(await client.ping())
                result["receiptDuringFault"] = bool(await client.exists(f"{namespace}receipt:{token}"))
                relay.restore()
                restored_at = time.monotonic()
                recovery_token = uuid4().hex
                await asyncio.to_thread(producer.send_task, "runtime.redis_probe", args=[recovery_token])
                try:
                    await wait_receipt(client, namespace, recovery_token, budget)
                    result.update(status="passed", recoverySeconds=round(time.monotonic() - restored_at, 3))
                except TimeoutError:
                    result.update(status="failed", error="consumer recovery deadline exceeded")
                result["inflightReceiptAfterRestore"] = bool(await client.exists(f"{namespace}receipt:{token}"))
                result.update(
                    droppedBytes=relay.dropped_bytes, acceptedConnections=relay.accepted, workerAlive=worker.is_alive()
                )
            except Exception as error:
                result.update(status="blocked", error=type(error).__name__)
            finally:
                if worker is not None and worker.pid:
                    worker.terminate()
                    await asyncio.to_thread(worker.join, 5)
                    if worker.is_alive():
                        worker.kill()
                        await asyncio.to_thread(worker.join, 5)
                    result["workerStopped"] = not worker.is_alive()
                    if worker.is_alive():
                        result.update(status="blocked", error="diagnostic worker cleanup deadline exceeded")
                await relay.close()
                if producer:
                    producer.close()
                try:
                    result["cleanedKeys"] = await cleanup(client, namespace)
                    async with Redis.from_url(
                        backend_url, socket_timeout=3, socket_connect_timeout=3
                    ) as backend_client:
                        result["cleanedBackendKeys"] = await cleanup(backend_client, namespace)
                except Exception as error:
                    result.update(status="blocked", cleanupError=type(error).__name__, residualPrefix=namespace)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="JSON evidence, outside tracked source")
    parser.add_argument("--fault-seconds", type=float, default=5)
    parser.add_argument("--recovery-seconds", type=float, default=120)
    parser.add_argument("--pool", choices=("solo", "prefork"), default="solo")
    args = parser.parse_args()
    if not 1 <= args.fault_seconds <= 30 or not 1 <= args.recovery_seconds <= 120:
        parser.error("fault must be 1..30s and recovery 1..120s")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    events = args.output.with_suffix(".events.jsonl")

    def record(value):
        with events.open("a") as output:
            output.write(json.dumps({"timestamp": datetime.now(UTC).isoformat(), **value}) + "\n")

    async def run():
        try:
            settings = CelerySettings(_env_file=None, **dotenv_values(SERVICE_ROOT / ".env"))
            local_redis_url(settings.celery_app_broker, 5)
            local_redis_url(settings.celery_app_backend, 6)
            versions = {name: importlib.metadata.version(name) for name in ("celery", "kombu", "redis", "billiard")}
            configuration = settings.model_dump(exclude={"redis_password", "celery_app_broker", "celery_app_backend"})
            summary = {
                "versions": versions,
                "python": sys.version.split()[0],
                "target": "local Redis DB 5/6",
                "revision": (
                    await asyncio.to_thread(
                        subprocess.check_output, ["git", "rev-parse", "HEAD"], cwd=SERVICE_ROOT, text=True
                    )
                ).strip(),
                "codeFingerprint": hashlib.sha256(
                    b"".join(
                        (SERVICE_ROOT / name).read_bytes()
                        for name in (
                            "src/settings.py",
                            "src/workers/app_factory.py",
                            "src/workers/redis_transport.py",
                            "tests/runtime/redis_recovery.py",
                            "tests/runtime/diagnostic_task.py",
                        )
                    )
                ).hexdigest(),
                "configurationFingerprint": hashlib.sha256(
                    json.dumps(configuration, sort_keys=True).encode()
                ).hexdigest(),
                "options": {
                    "faultSeconds": args.fault_seconds,
                    "recoverySeconds": args.recovery_seconds,
                    "pool": args.pool,
                },
            }
            summary["scenarios"] = [
                await scenario(settings, mode, args.fault_seconds, args.recovery_seconds, record, pool=args.pool)
                for mode in ("disconnect", "half-open")
            ]
            summary["status"] = (
                "passed" if all(item["status"] == "passed" for item in summary["scenarios"]) else "failed"
            )
        except Exception as error:
            summary = {"status": "blocked", "error": type(error).__name__}
        args.output.write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary))
        return 0 if summary["status"] == "passed" else 1

    return asyncio.run(run())


if __name__ == "__main__":
    raise SystemExit(main())
