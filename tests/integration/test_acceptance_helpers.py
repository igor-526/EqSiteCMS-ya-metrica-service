"""Local app target guard and bounded owned-schema cleanup; no root helper changes."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL

from . import conftest as acceptance
from .conftest import app_pg_context, drop_owned_schema


@pytest.fixture
def app_values():
    return {
        "POSTGRES_HOST": "eqsitecms-db-ya-metrica",
        "POSTGRES_PORT": "5432",
        "POSTGRES_DB": "eqsitecmsyametrica",
        "POSTGRES_USER": "app",
        "POSTGRES_PASSWORD": "sentinel-secret",
    }


@pytest.mark.parametrize(
    "host,port", [("127.0.0.1", 5439), ("localhost", 5439), ("eqsitecms-db-ya-metrica", 5432), ("db-ya-metrica", 5432)]
)
def test_allows_current_app_target_without_new_permit(app_values, host, port):
    target = URL.create(
        "postgresql", username="app", password="sentinel-secret", host=host, port=port, database="eqsitecmsyametrica"
    )
    context = app_pg_context(target.render_as_string(hide_password=False), values=app_values)
    assert context["url"].host == "127.0.0.1"
    assert context["url"].database == "eqsitecmsyametrica"
    assert "sentinel-secret" not in repr(context)
    assert context["resource"]["schema"].startswith("eqsite_runtime_")


@pytest.mark.parametrize(
    "changes",
    [
        {"host": "external.invalid"},
        {"host": "198.51.100.1"},
        {"host": "eqsitecms-db-seo"},
        {"port": 5432},
        {"database": "another"},
        {"database": "app_test"},
        {"username": "foreign"},
        {"password": "foreign"},
        {"query": {"host": "external.invalid"}},
    ],
)
def test_denies_foreign_target_and_redacts(app_values, changes):
    target = URL.create(
        "postgresql",
        username="app",
        password="sentinel-secret",
        host="127.0.0.1",
        port=5439,
        database="eqsitecmsyametrica",
    ).set(**changes)
    with pytest.raises(ValueError, match="current local app") as failure:
        app_pg_context(target.render_as_string(hide_password=False), values=app_values)
    assert "sentinel-secret" not in str(failure.value)
    assert "postgresql" not in str(failure.value)


def test_refuses_external_app_configuration(app_values):
    with pytest.raises(ValueError, match="current local app"):
        app_pg_context(values={**app_values, "POSTGRES_HOST": "external.invalid"})


@pytest.mark.parametrize("target", ["postgresql://sentinel-secret@localhost:bad/app", "sentinel-secret"])
def test_malformed_url_is_redacted(app_values, target):
    with pytest.raises(ValueError, match="current local app") as failure:
        app_pg_context(target, values=app_values)
    assert "sentinel-secret" not in str(failure.value)


@pytest.mark.parametrize("schema", ["public", "other", 'eqsite_runtime_bad"; DROP SCHEMA public'])
async def test_cleanup_refuses_non_owned_schema_before_sql(schema):
    connection = AsyncMock()
    with pytest.raises(ValueError, match="owned diagnostic schema"):
        await drop_owned_schema(connection, schema)
    connection.execute.assert_not_awaited()


async def test_cleanup_executes_one_exact_schema_statement(app_values):
    connection = AsyncMock()
    schema = app_pg_context(values=app_values)["resource"]["schema"]
    await drop_owned_schema(connection, schema)
    connection.execute.assert_awaited_once()
    assert str(connection.execute.call_args.args[0]) == f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'


@pytest.mark.parametrize("phase", ["setup", "body", "cleanup"])
async def test_partial_schema_lifecycle_cleans_and_disposes(app_values, monkeypatch, phase):
    context = app_pg_context(values=app_values)
    schema = context["resource"]["schema"]
    connection = AsyncMock()
    engine = MagicMock()
    engine.begin.return_value.__aenter__ = AsyncMock(return_value=connection)
    engine.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    engine.dispose = AsyncMock()
    monkeypatch.setattr(acceptance, "app_pg_context", lambda target: context)
    monkeypatch.setattr(acceptance, "create_async_engine", lambda *args, **kwargs: engine)
    if phase == "setup":
        connection.execute.side_effect = [RuntimeError("synthetic failure"), None]
    elif phase == "cleanup":
        connection.execute.side_effect = [None, RuntimeError("synthetic failure")]
    generator = acceptance.qa_infra_context.__wrapped__(SimpleNamespace(node=SimpleNamespace(path=Path("pg.py"))))
    with pytest.raises(RuntimeError, match="synthetic failure"):
        if phase == "setup":
            await anext(generator)
        else:
            assert await anext(generator) is context
            if phase == "body":
                await generator.athrow(RuntimeError("synthetic failure"))
            else:
                await generator.aclose()
    assert [str(call.args[0]) for call in connection.execute.call_args_list] == [
        f'CREATE SCHEMA "{schema}"',
        f'DROP SCHEMA IF EXISTS "{schema}" CASCADE',
    ]
    engine.dispose.assert_awaited_once()


@pytest.mark.infrastructure
async def test_current_database_schema_and_rollback(pg_engine, qa_infra_context):
    schema = qa_infra_context["resource"]["schema"]
    async with pg_engine.connect() as connection:
        assert await connection.scalar(text("SELECT current_database()")) == qa_infra_context["identity"]["database"]
        assert await connection.scalar(text("SHOW search_path")) == schema
        assert await connection.scalar(text("SELECT current_schema()")) == schema
        await connection.execute(text('CREATE TABLE "qa_isolation_probe" (value integer)'))
        await connection.execute(text('INSERT INTO "qa_isolation_probe" VALUES (1)'))
        await connection.rollback()
    async with pg_engine.connect() as connection:
        assert await connection.scalar(text("SELECT to_regclass('qa_isolation_probe')")) is None
