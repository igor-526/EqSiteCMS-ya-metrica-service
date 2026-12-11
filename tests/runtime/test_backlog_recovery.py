from unittest.mock import patch
from uuid import uuid4

import pytest
from celery import current_app  # type: ignore[import-untyped]

from settings import CelerySettings

from .backlog_recovery import (
    _old_signal_probe_app,
    build_parser,
    cleanup_probe_keys,
    probe_app,
    residual_probe_keys,
    validate_owned_schema,
)


@pytest.fixture(autouse=True)
def preserve_current_app():
    previous = current_app._get_current_object()
    try:
        yield
    finally:
        previous.set_current()


def test_probe_keeps_three_actual_beat_entries_but_never_routes_to_business_queues():
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    app = probe_app(CelerySettings(_env_file=None, REDIS_PASSWORD="test-only"), namespace)
    try:
        app.loader.import_default_modules()
        assert [queue.name for queue in app.conf.task_queues] == ["backlog_probe"]
        assert app.conf.task_default_queue == "backlog_probe"
        assert app.conf.task_routes == {} and not app.conf.worker_enable_remote_control
        assert len(app.conf.beat_schedule) == 3
        assert app.conf.broker_transport_options["global_keyprefix"] == namespace
        assert not any(name.endswith("tick") or name == "metrica.process_account" for name in app.tasks)
        for entry in app.conf.beat_schedule.values():
            assert entry["options"]["expires"] == 60
            with patch("tests.runtime.backlog_recovery.Redis.from_url") as constructor:
                token = uuid4().hex
                app.tasks[entry["task"]].run(token)
                constructor.return_value.__enter__.return_value.set.assert_called_once_with(
                    f"{namespace}receipt:{token}", "executed", ex=120
                )
                with pytest.raises(ValueError):
                    app.tasks[entry["task"]].run("foreign-key")
    finally:
        app.close()


def test_probe_rejects_foreign_prefix():
    with pytest.raises(ValueError):
        probe_app(CelerySettings(_env_file=None, REDIS_PASSWORD="test-only"), "ya_metrica")


def test_cleanup_covers_both_existing_redis_databases_and_only_owned_prefix():
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    settings = CelerySettings(
        _env_file=None,
        REDIS_PASSWORD="test-only",
        CELERY_APP_BROKER="redis://127.0.0.1:6379/5",
        CELERY_APP_BACKEND="redis://127.0.0.1:6379/6",
    )
    with patch("tests.runtime.backlog_recovery.Redis.from_url") as constructor:
        client = constructor.return_value.__enter__.return_value
        client.scan_iter.return_value = [namespace + "receipt"]
        assert cleanup_probe_keys(settings, namespace) == {"5": 1, "6": 1}
        assert [call.args[0].rsplit("/", 1)[1] for call in constructor.call_args_list] == ["5", "6"]
        for call in client.scan_iter.call_args_list:
            assert call.kwargs == {"match": namespace + "*", "count": 100}
        assert client.delete.call_count == 2
        client.delete.assert_called_with(namespace + "receipt")


def test_cleanup_refuses_foreign_prefix_before_connecting():
    with patch("tests.runtime.backlog_recovery.Redis.from_url") as constructor:
        with pytest.raises(ValueError):
            cleanup_probe_keys(CelerySettings(_env_file=None, REDIS_PASSWORD="test-only"), "ya_metrica")
        constructor.assert_not_called()


def test_residual_probe_keys_checks_both_databases_and_refuses_foreign_prefix():
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    settings = CelerySettings(
        _env_file=None,
        REDIS_PASSWORD="test-only",
        CELERY_APP_BROKER="redis://127.0.0.1:6379/5",
        CELERY_APP_BACKEND="redis://127.0.0.1:6379/6",
    )
    with patch("tests.runtime.backlog_recovery.Redis.from_url") as constructor:
        client = constructor.return_value.__enter__.return_value
        client.scan_iter.return_value = []
        assert residual_probe_keys(settings, namespace) == {"5": 0, "6": 0}
        assert [call.args[0].rsplit("/", 1)[1] for call in constructor.call_args_list] == ["5", "6"]
    with patch("tests.runtime.backlog_recovery.Redis.from_url") as constructor:
        with pytest.raises(ValueError):
            residual_probe_keys(settings, "ya_metrica")
        constructor.assert_not_called()


@pytest.mark.parametrize(
    "schema", ["public", "other", "eqsite_runtime_short", 'eqsite_runtime_bad"; DROP SCHEMA public']
)
def test_validate_owned_schema_rejects_non_owned(schema):
    with pytest.raises(ValueError, match="owned diagnostic schema"):
        validate_owned_schema(schema)


def test_validate_owned_schema_accepts_uuid_schema():
    schema = f"eqsite_runtime_{uuid4().hex}"
    assert validate_owned_schema(schema) == schema


def test_old_signal_probe_app_enforces_isolation_and_validates_scope():
    namespace = f"eqsite:runtime:{uuid4().hex}:"
    schema = f"eqsite_runtime_{uuid4().hex}"
    settings = CelerySettings(_env_file=None, REDIS_PASSWORD="test-only")
    with pytest.raises(ValueError):
        _old_signal_probe_app(settings, "ya_metrica", schema, 2, [])
    with pytest.raises(ValueError):
        _old_signal_probe_app(settings, namespace, "public", 2, [])
    app = _old_signal_probe_app(settings, namespace, schema, 2, [])
    try:
        assert [queue.name for queue in app.conf.task_queues] == ["old_backlog_probe"]
        assert app.conf.task_default_queue == "old_backlog_probe"
        assert app.conf.task_routes == {} and not app.conf.worker_enable_remote_control
        assert app.conf.broker_transport_options["global_keyprefix"] == namespace
        assert app.conf.result_backend_transport_options["global_keyprefix"] == namespace
        assert "metrica.dispatch_ready" in app.tasks
        assert "metrica.process_account" not in app.tasks
    finally:
        app.close()


def test_cli_parser_allows_running_without_output_flag():
    args = build_parser().parse_args([])
    assert args.output is None
    assert args.baseline is False
