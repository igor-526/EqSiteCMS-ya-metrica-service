import asyncio
import json
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from time import monotonic
from typing import Protocol
from uuid import UUID, uuid4

from celery import Celery  # type: ignore[import-untyped]
from redis import Redis


class GuardStoreProtocol(Protocol):
    def get(self, name: str) -> object: ...

    def set(self, name: str, value: str, *, nx: bool, px: int) -> object: ...

    def eval(self, script: str, numkeys: int, *keys_and_args: str) -> object: ...


class DispatchOwnershipLost(RuntimeError):
    pass


def _parse_cursor_uuid(value: object) -> UUID | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


class DispatchLease:
    def __init__(self, guard: DispatchGuard, token: str, started: float) -> None:
        self._guard = guard
        self._token = token
        self._deadline = started + guard._ttl_ms / 1000
        self._lost = False
        self._cursor_key = f"{guard._key}:cursor"

    def __call__(self) -> None:
        self.check()

    def check(self) -> None:
        if self._lost or monotonic() >= self._deadline:
            self._lost = True
            raise DispatchOwnershipLost("Periodic dispatch ownership lost")

    async def load_cursor(self) -> tuple[UUID | None, UUID | None]:
        self.check()
        started = monotonic()
        try:
            raw = await asyncio.wait_for(
                asyncio.to_thread(self._guard._store.get, self._cursor_key),
                timeout=self._deadline - started,
            )
        except Exception:
            self._lost = True
            raise DispatchOwnershipLost("Periodic dispatch ownership lost") from None
        self.check()
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="ignore")
        if not isinstance(raw, str) or not raw:
            return None, None
        try:
            payload = json.loads(raw)
        except ValueError:
            return None, None
        if not isinstance(payload, dict):
            return None, None
        return _parse_cursor_uuid(payload.get("recovery_after")), _parse_cursor_uuid(payload.get("queued_after"))

    async def save_cursor(
        self, *, recovery_after: UUID | None, queued_after: UUID | None, ttl_seconds: int = 3600
    ) -> None:
        if not 1 <= ttl_seconds <= 86400:
            raise ValueError("cursor TTL must be between 1 and 86400 seconds")
        self.check()
        started = monotonic()
        encoded = (
            ""
            if recovery_after is None and queued_after is None
            else json.dumps(
                {
                    "recovery_after": str(recovery_after) if recovery_after is not None else None,
                    "queued_after": str(queued_after) if queued_after is not None else None,
                }
            )
        )
        try:
            saved = await asyncio.wait_for(
                asyncio.to_thread(
                    self._guard._store.eval,
                    "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    "if ARGV[2] == '' then redis.call('del', KEYS[2]) "
                    "else redis.call('set', KEYS[2], ARGV[2], 'EX', ARGV[3]) end "
                    "return 1 else return 0 end",
                    2,
                    self._guard._key,
                    self._cursor_key,
                    self._token,
                    encoded,
                    str(ttl_seconds),
                ),
                timeout=self._deadline - started,
            )
            self.check()
            if saved != 1:
                raise DispatchOwnershipLost("Periodic dispatch ownership lost")
        except Exception:
            self._lost = True
            raise DispatchOwnershipLost("Periodic dispatch ownership lost") from None

    async def renew(self) -> None:
        self.check()
        started = monotonic()
        try:
            renewed = await asyncio.wait_for(
                asyncio.to_thread(
                    self._guard._store.eval,
                    "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    "return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end",
                    1,
                    self._guard._key,
                    self._token,
                    str(self._guard._ttl_ms),
                ),
                timeout=self._deadline - started,
            )
            self.check()
            if renewed != 1:
                raise DispatchOwnershipLost("Periodic dispatch ownership lost")
            self._deadline = started + self._guard._ttl_ms / 1000
        except Exception:
            self._lost = True
            raise DispatchOwnershipLost("Periodic dispatch ownership lost") from None

    async def maintain(self) -> None:
        while True:
            await asyncio.sleep(self._guard._ttl_ms / 3000)
            await self.renew()


class DispatchGuard:
    def __init__(self, store: GuardStoreProtocol, key: str, *, ttl_seconds: float = 60) -> None:
        if not 0 < ttl_seconds <= 300:
            raise ValueError("guard TTL must be positive and at most 300 seconds")
        self._store = store
        self._key = key
        self._ttl_ms = max(1, int(ttl_seconds * 1000))

    @contextmanager
    def _lease(self) -> Iterator[DispatchLease | None]:
        token = uuid4().hex
        started = monotonic()
        acquired = bool(self._store.set(self._key, token, nx=True, px=self._ttl_ms))
        lease = DispatchLease(self, token, started) if acquired else None
        try:
            yield lease
        finally:
            if lease is not None:
                try:
                    self._store.eval(
                        "if redis.call('get', KEYS[1]) == ARGV[1] then "
                        "return redis.call('del', KEYS[1]) else return 0 end",
                        1,
                        self._key,
                        token,
                    )
                except Exception:
                    if not lease._lost:
                        raise

    @contextmanager
    def hold(self) -> Iterator[bool]:
        with self._lease() as lease:
            yield lease is not None

    async def run(self, operation: Callable[[DispatchLease], Awaitable[None]]) -> bool:
        with self._lease() as lease:
            if lease is None:
                return False
            lease.check()

            async def execute() -> None:
                await operation(lease)

            work = asyncio.create_task(execute())
            renewal = asyncio.create_task(lease.maintain())
            try:
                finished, _ = await asyncio.wait((work, renewal), return_when=asyncio.FIRST_COMPLETED)
                if renewal in finished:
                    work.cancel()
                    await asyncio.gather(work, return_exceptions=True)
                    await renewal
                await work
                lease.check()
                return True
            finally:
                for task in (work, renewal):
                    task.cancel()
                await asyncio.gather(work, renewal, return_exceptions=True)


@contextmanager
def _periodic_guard(app: Celery, kind: str) -> Iterator[DispatchGuard]:
    if kind not in {"dispatch_ready", "dispatch_maintenance", "replay_intents"}:
        raise ValueError("invalid periodic dispatch kind")
    prefix = app.conf.broker_transport_options.get("global_keyprefix", "")
    with app.connection_for_write() as connection, connection.channel() as channel:
        with Redis(connection_pool=channel.client.connection_pool) as store:
            yield DispatchGuard(store, f"{prefix}ya-metrica:dispatch-guard:{kind}")


@contextmanager
def periodic_dispatch_guard(app: Celery, kind: str) -> Iterator[bool]:
    with _periodic_guard(app, kind) as guard, guard.hold() as acquired:
        yield acquired


async def run_periodic_dispatch(app: Celery, kind: str, operation: Callable[[DispatchLease], Awaitable[None]]) -> bool:
    with _periodic_guard(app, kind) as guard:
        return await guard.run(operation)
