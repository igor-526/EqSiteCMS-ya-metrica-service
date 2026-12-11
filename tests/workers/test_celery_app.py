from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from settings import CelerySettings
from workers.app_factory import create_celery_app
from workers.dispatcher import CeleryParseDispatcher
from workers.redis_transport import Channel, Transport


def test_app_configuration_and_discovery():
    settings = CelerySettings(_env_file=None, REDIS_PASSWORD="test-only")
    app = create_celery_app(settings, 17)
    try:
        conf = app.conf
        assert app.main == "ya-metrica-service"
        assert conf.task_default_queue == "ya_metrica"
        assert [q.name for q in conf.task_queues] == ["ya_metrica", "ya_metrica_cleanup", "ya_metrica_merge"]
        assert conf.task_serializer == conf.result_serializer == "json"
        assert conf.accept_content == ["json"]
        assert conf.task_acks_late and conf.task_reject_on_worker_lost and conf.task_ignore_result
        assert conf.task_expires == 3600
        assert conf.worker_prefetch_multiplier == 1
        assert conf.broker_transport_options == {
            "visibility_timeout": 3600,
            "socket_timeout": 5,
            "socket_connect_timeout": 5,
            "socket_keepalive": True,
            "health_check_interval": 10,
            "retry_on_timeout": True,
        }
        assert conf.broker_connection_retry and conf.broker_connection_retry_on_startup
        assert conf.broker_connection_max_retries is None
        assert conf.beat_schedule == {
            "metrica-dispatch-ready": {"task": "metrica.dispatch_ready", "schedule": 17, "options": {"expires": 60}},
            "metrica-dispatch-maintenance": {
                "task": "metrica.dispatch_maintenance",
                "schedule": 17,
                "options": {"expires": 60},
            },
            "metrica-replay-intents": {"task": "metrica.replay_intents", "schedule": 17, "options": {"expires": 60}},
        }
        assert conf.task_routes == {
            "metrica.cleanup_tick": {"queue": "ya_metrica_cleanup"},
            "metrica.merge_tick": {"queue": "ya_metrica_merge"},
        }
        app.loader.import_default_modules()
        for name in ["cleanup_tick", "merge_tick", "dispatch_maintenance", "replay_intents"]:
            assert f"metrica.{name}" in app.tasks
        for name in ["metrica.process_account", "metrica.dispatch_ready"]:
            assert name in app.tasks
            assert app.tasks[name].max_retries == 3
            assert app.tasks[name].retry_backoff is True
    finally:
        app.close()


async def test_dispatcher_only_sends_account_id():
    app = MagicMock()
    account = uuid4()
    await CeleryParseDispatcher(app).dispatch_account(account)
    app.send_task.assert_called_once_with("metrica.process_account", args=[str(account)], queue="ya_metrica")


async def test_dispatcher_propagates_broker_failure():
    app = MagicMock()
    app.send_task.side_effect = ConnectionError("broker unavailable")
    with pytest.raises(ConnectionError):
        await CeleryParseDispatcher(app).dispatch_account(uuid4())


def test_redis_constructor_kwargs_for_broker_and_backend():
    settings = CelerySettings(
        _env_file=None,
        REDIS_PASSWORD="test-only",
        CELERY_BROKER_SOCKET_TIMEOUT_SECONDS=7,
        CELERY_BROKER_CONNECT_TIMEOUT_SECONDS=2,
        CELERY_BROKER_HEALTH_CHECK_INTERVAL_SECONDS=11,
        CELERY_BACKEND_SOCKET_TIMEOUT_SECONDS=8,
        CELERY_BACKEND_CONNECT_TIMEOUT_SECONDS=3,
        CELERY_BACKEND_HEALTH_CHECK_INTERVAL_SECONDS=13,
        CELERY_BACKEND_MAX_RETRIES=4,
    )
    app = create_celery_app(settings, 17, task_packages=())
    try:
        with patch("redis.Redis.ping", return_value=True), app.connection_for_read() as connection:
            channel = connection.channel()
            assert type(connection.transport) is Transport
            assert type(channel) is Channel
            broker = channel.client.connection_pool.connection_kwargs
            for name, expected in {
                "socket_timeout": 7,
                "socket_connect_timeout": 2,
                "socket_keepalive": True,
                "health_check_interval": 11,
                "retry_on_timeout": True,
                "db": 5,
            }.items():
                assert broker[name] == expected
            channel.close()
        backend = app.backend.client.connection_pool.connection_kwargs
        for name, expected in {
            "socket_timeout": 8,
            "socket_connect_timeout": 3,
            "socket_keepalive": True,
            "health_check_interval": 13,
            "retry_on_timeout": True,
            "db": 6,
        }.items():
            assert backend[name] == expected
        assert app.backend.retry_policy["max_retries"] == 4
        assert app.conf.result_backend_always_retry
        assert app.conf.result_backend_max_retries == 4
    finally:
        app.close()


@pytest.mark.parametrize(
    "name,value",
    [
        ("CELERY_BROKER_SOCKET_TIMEOUT_SECONDS", 0),
        ("CELERY_BACKEND_SOCKET_TIMEOUT_SECONDS", 31),
        ("CELERY_BROKER_CONNECT_TIMEOUT_SECONDS", -1),
        ("CELERY_BACKEND_CONNECT_TIMEOUT_SECONDS", 0),
        ("CELERY_BROKER_HEALTH_CHECK_INTERVAL_SECONDS", 0),
        ("CELERY_BACKEND_HEALTH_CHECK_INTERVAL_SECONDS", -1),
        ("CELERY_BACKEND_MAX_RETRIES", 11),
    ],
)
def test_recovery_settings_are_bounded(name, value):
    with pytest.raises(ValueError):
        CelerySettings(_env_file=None, REDIS_PASSWORD="test-only", **{name: value})


def test_celery_app_injects_enqueued_at_and_attaches_idempotent_telemetry():
    from celery.signals import worker_ready  # type: ignore[import-untyped]

    from clients.runtime_metrics import WorkerRuntimeTelemetryPublisher

    settings = CelerySettings(_env_file=None, REDIS_PASSWORD="test-only")
    app1 = create_celery_app(settings, 17, task_packages=(), progress_ttl_seconds=420)
    receivers_after_first = len(worker_ready.receivers)
    app2 = create_celery_app(settings, 17, task_packages=(), progress_ttl_seconds=420)
    try:
        assert isinstance(app1._runtime_telemetry, WorkerRuntimeTelemetryPublisher)
        assert len(worker_ready.receivers) == receivers_after_first
        msg = app1.amqp.as_task_v2("task-1", "metrica.dispatch_ready", args=[], kwargs={}, expires=60)
        assert isinstance(msg.headers.get("enqueued_at"), float)
    finally:
        app1.close()
        app2.close()
