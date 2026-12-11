import re

from celery import Celery  # type: ignore[import-untyped]
from redis import Redis


def validate_namespace(namespace: str) -> None:
    if not re.fullmatch(r"eqsite:runtime:[0-9a-f]{32}:", namespace):
        raise ValueError("invalid diagnostic namespace")


def register_diagnostic_task(app: Celery, namespace: str, broker_url: str) -> None:
    validate_namespace(namespace)

    @app.task(name="runtime.redis_probe", ignore_result=True, shared=False, lazy=False)
    def probe(token: str) -> None:
        if not re.fullmatch(r"[0-9a-f]{32}", token):
            raise ValueError("invalid diagnostic token")
        with Redis.from_url(broker_url, socket_timeout=3, socket_connect_timeout=3) as client:
            client.set(f"{namespace}receipt:{token}", "executed", nx=True, ex=300)
