"""Current local app PostgreSQL, with bounded test-owned schema lifecycle."""

import asyncio
import importlib
import logging
import os
import re
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from sqlalchemy import event, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

import models  # noqa: F401
from utils.basemodel import metadata


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items):
    """Infrastructure is transitive: default suite must never enter permit fixtures.

    Mark before pytest's -m deselection, including older PG tests without a marker.
    Explicit acceptance still fails closed through qa_infra_context; no skips added.
    """
    for item in items:
        if "qa_infra_context" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.infrastructure)


def infra_support():
    """Explicit test-support only; standalone unit collection never imports infra."""
    raw = os.environ.get("QA_TEST_SUPPORT_ROOT")
    if not raw:
        pytest.fail("BLOCKED: explicit QA_TEST_SUPPORT_ROOT required; no application fallback")
    support = Path(raw).resolve()
    if not (support / "infra" / "contracts.py").is_file():
        pytest.fail("BLOCKED: shared infrastructure support unavailable")
    sys.path.insert(0, str(support))
    return importlib.import_module("infra")


def app_pg_context(target: str | None = None, *, values=None) -> dict:
    values = values if values is not None else dotenv_values(Path(__file__).resolve().parents[2] / ".env")
    expected = URL.create(
        "postgresql+asyncpg",
        username=values.get("POSTGRES_USER"),
        password=values.get("POSTGRES_PASSWORD"),
        host="127.0.0.1",
        port=5439,
        database=values.get("POSTGRES_DB"),
    )
    try:
        app_host = values.get("POSTGRES_HOST")
        app_port = int(values.get("POSTGRES_PORT", "5432"))
        allowed_targets = {
            ("eqsitecms-db-ya-metrica", 5432),
            ("db-ya-metrica", 5432),
            ("127.0.0.1", 5439),
            ("localhost", 5439),
        }
        if not all(((app_host, app_port) in allowed_targets, bool(expected.database))):
            raise ValueError
        selected = make_url(target) if target else expected
        if not all(
            (
                selected.drivername in {"postgresql", "postgresql+asyncpg"},
                (selected.host, selected.port) in allowed_targets,
                selected.database == expected.database,
                selected.username == expected.username,
                selected.password == expected.password,
                not selected.query,
            )
        ):
            raise ValueError
    except ValueError, TypeError, ArgumentError:
        raise ValueError("blocked: not the current local app PostgreSQL target") from None
    schema = f"eqsite_runtime_{uuid4().hex}"
    return {
        "url": expected,
        "connect_args": {"server_settings": {"search_path": schema}, "command_timeout": 5},
        "version_table_schema": schema,
        "resource": {"schema": schema},
        "identity": {"host": "eqsitecms-db-ya-metrica", "port": 5432, "database": expected.database},
    }


async def drop_owned_schema(connection, schema: str) -> None:
    if not re.fullmatch(r"eqsite_runtime_[0-9a-f]{32}", schema):
        raise ValueError("blocked: not an owned diagnostic schema")
    await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))


@pytest.fixture
async def qa_infra_context(request):
    if request.node.path.name == "test_nats_broker.py":
        yield infra_support().load_context("nats")
        return
    context = app_pg_context(os.environ.get("TEST_DATABASE_URL"))
    schema = context["resource"]["schema"]
    engine = create_async_engine(
        context["url"], poolclass=NullPool, connect_args={"command_timeout": 5}, hide_parameters=True
    )
    try:
        async with asyncio.timeout(10), engine.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
        yield context
    finally:
        try:
            async with asyncio.timeout(10), engine.begin() as connection:
                await drop_owned_schema(connection, schema)
        finally:
            await engine.dispose()


@pytest.fixture
async def pg_schema_engine(qa_infra_context) -> AsyncIterator[AsyncEngine]:
    context = qa_infra_context
    url = make_url(context["url"]).set(drivername="postgresql+asyncpg")
    engine = create_async_engine(url, poolclass=NullPool, connect_args=context["connect_args"], hide_parameters=True)
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def pg_engine(pg_schema_engine: AsyncEngine) -> AsyncIterator[AsyncEngine]:
    async with pg_schema_engine.begin() as connection:
        await connection.run_sync(metadata.create_all)
    try:
        yield pg_schema_engine
    finally:
        async with pg_schema_engine.begin() as connection:
            await connection.run_sync(metadata.drop_all)


@pytest.fixture
async def pg_session(pg_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    async with AsyncSession(pg_engine) as session:
        yield session
        await session.rollback()


@pytest.fixture
def sql_statements(pg_engine, caplog):
    """Count statements during the measured call; never log bind values."""
    statements: list[str] = []
    logger = logging.getLogger("tests.page_stats.sql")
    caplog.set_level(logging.INFO, logger=logger.name)

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)
        logger.info("SQL: %s", statement)

    event.listen(pg_engine.sync_engine, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(pg_engine.sync_engine, "before_cursor_execute", capture)
