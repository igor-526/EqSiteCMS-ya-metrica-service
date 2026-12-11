import time
from ssl import CERT_REQUIRED
from urllib.parse import urlsplit

from celery import Celery, current_app  # type: ignore[import-untyped]
from celery.app.amqp import AMQP  # type: ignore[import-untyped]
from celery.signals import (  # type: ignore[import-untyped]
    worker_process_shutdown,
    worker_ready,
    worker_shutdown,
)
from kombu import Queue  # type: ignore[import-untyped]

from clients.runtime_metrics import WorkerRuntimeTelemetryPublisher
from settings import CelerySettings
from workers.redis_transport import register_reconnect_observer

_SIGNALS_CONNECTED = False


class _TimestampedAMQP(AMQP):
    """Inject lightweight publish timestamp metadata without altering task bodies."""

    def as_task_v2(self, *args, **kwargs):
        message = super().as_task_v2(*args, **kwargs)
        message.headers.setdefault("enqueued_at", round(time.time(), 3))
        return message


def _get_app_telemetry(app: object) -> WorkerRuntimeTelemetryPublisher | None:
    telemetry = getattr(app, "_runtime_telemetry", None)
    return telemetry if isinstance(telemetry, WorkerRuntimeTelemetryPublisher) else None


def _on_worker_ready(sender=None, **kwargs) -> None:
    telemetry = _get_app_telemetry(getattr(sender, "app", None))
    if telemetry is not None:
        telemetry.record_worker_ready()


def _on_worker_shutdown(sender=None, **kwargs) -> None:
    telemetry = _get_app_telemetry(getattr(sender, "app", None))
    if telemetry is not None:
        telemetry.record_worker_shutdown()


def _on_worker_process_shutdown(sender=None, pid=None, exitcode=None, **kwargs) -> None:
    app = getattr(sender, "app", None) or current_app._get_current_object()
    telemetry = _get_app_telemetry(app)
    if telemetry is not None:
        telemetry.record_child_exit(exitcode=exitcode)


def _connect_worker_signals_once() -> None:
    global _SIGNALS_CONNECTED
    if _SIGNALS_CONNECTED:
        return
    worker_ready.connect(_on_worker_ready, weak=False)
    worker_shutdown.connect(_on_worker_shutdown, weak=False)
    worker_process_shutdown.connect(_on_worker_process_shutdown, weak=False)
    _SIGNALS_CONNECTED = True


def configure_worker_runtime_telemetry(
    app: Celery,
    *,
    ttl_seconds: int = 600,
    key_prefix: str | None = None,
) -> WorkerRuntimeTelemetryPublisher:
    prefix = str(app.conf.broker_transport_options.get("global_keyprefix", "")) if key_prefix is None else key_prefix
    publisher = WorkerRuntimeTelemetryPublisher(
        redis_url=str(app.conf.broker_url),
        ttl_seconds=ttl_seconds,
        key_prefix=prefix,
    )
    app._runtime_telemetry = publisher
    register_reconnect_observer(prefix, publisher)
    _connect_worker_signals_once()
    return publisher


def create_celery_app(
    settings: CelerySettings,
    interval: int,
    *,
    task_packages: tuple[str, ...] = ("workers.tasks",),
    progress_ttl_seconds: int = 600,
) -> Celery:
    app = Celery(
        settings.celery_app_main,
        broker=settings.celery_app_broker,
        backend=settings.celery_app_backend,
        amqp=_TimestampedAMQP,
    )
    app.conf.update(
        task_queues=(Queue("ya_metrica"), Queue("ya_metrica_cleanup"), Queue("ya_metrica_merge")),
        task_routes={
            "metrica.cleanup_tick": {"queue": "ya_metrica_cleanup"},
            "metrica.merge_tick": {"queue": "ya_metrica_merge"},
        },
        task_default_queue="ya_metrica",
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        task_expires=3600,
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        task_ignore_result=True,
        broker_connection_retry=True,
        broker_connection_retry_on_startup=True,
        broker_connection_max_retries=None,
        broker_transport="workers.redis_transport:Transport",
        broker_use_ssl={"ssl_cert_reqs": CERT_REQUIRED}
        if urlsplit(settings.celery_app_broker).scheme == "rediss"
        else False,
        broker_transport_options={
            "visibility_timeout": 3600,
            "socket_timeout": settings.broker_socket_timeout_seconds,
            "socket_connect_timeout": settings.broker_connect_timeout_seconds,
            "socket_keepalive": settings.broker_socket_keepalive,
            "health_check_interval": settings.broker_health_check_interval_seconds,
            "retry_on_timeout": settings.broker_retry_on_timeout,
        },
        redis_socket_timeout=settings.backend_socket_timeout_seconds,
        redis_socket_connect_timeout=settings.backend_connect_timeout_seconds,
        redis_socket_keepalive=settings.backend_socket_keepalive,
        redis_backend_health_check_interval=settings.backend_health_check_interval_seconds,
        redis_retry_on_timeout=settings.backend_retry_on_timeout,
        result_backend_always_retry=True,
        result_backend_max_retries=settings.backend_max_retries,
        result_backend_transport_options={"retry_policy": {"max_retries": settings.backend_max_retries}},
        beat_schedule={
            "metrica-dispatch-ready": {
                "task": "metrica.dispatch_ready",
                "schedule": interval,
                "options": {"expires": 60},
            },
            "metrica-dispatch-maintenance": {
                "task": "metrica.dispatch_maintenance",
                "schedule": interval,
                "options": {"expires": 60},
            },
            "metrica-replay-intents": {
                "task": "metrica.replay_intents",
                "schedule": interval,
                "options": {"expires": 60},
            },
        },
    )
    configure_worker_runtime_telemetry(app, ttl_seconds=progress_ttl_seconds, key_prefix="")
    app.autodiscover_tasks(task_packages, related_name=None)
    return app
