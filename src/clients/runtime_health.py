from collections.abc import Callable

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


class RuntimeHealthAdapter:
    def __init__(
        self,
        *,
        engine: AsyncEngine,
        redis_url: str | Callable[[], str],
        consumer_ready: Callable[[], bool],
    ) -> None:
        self._engine = engine
        self._redis_url = redis_url
        self._consumer_ready = consumer_ready

    def consumer_ready(self) -> bool:
        return self._consumer_ready()

    async def check_postgres(self) -> bool:
        async with self._engine.connect() as connection:
            return await connection.scalar(text("SELECT 1")) == 1

    async def check_redis(self) -> bool:
        url = self._redis_url() if callable(self._redis_url) else self._redis_url
        client = Redis.from_url(url, socket_connect_timeout=1.5, socket_timeout=1.5)
        try:
            return bool(await client.ping())
        finally:
            await client.aclose()
