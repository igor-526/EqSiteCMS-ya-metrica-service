import logging
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from core.entities.metrica_parse import ParseErrorCode, ParseKind, ParseTask
from core.exceptions.yandex import YandexClientException
from core.protocols.repositories.metrica_parse import LeaseLostError
from core.services.parse_job_factory import ParseJob
from core.services.parse_retry_policy import ParseExecutionError, RetryPolicy
from core.services.parse_task_runner import TaskRunner


@pytest.fixture
def env():
    events = []
    task = ParseTask(
        run_id=uuid4(),
        equestrian_id=uuid4(),
        counter_id="123",
        yandex_account_id=uuid4(),
        kind=ParseKind.PAGES,
        date_from=date(2026, 10, 21),
        date_to=date(2026, 10, 25),
        sequence=1,
        max_attempts=3,
        locked_by="worker",
    )
    now = datetime(2026, 10, 26, tzinfo=UTC)

    @asynccontextmanager
    async def begin():
        events.append("begin")
        try:
            yield
        except BaseException:
            events.append("rollback")
            raise
        else:
            events.append("commit")

    def action(name, result=None):
        async def call(*args, **kwargs):
            events.append(name)
            return result

        return AsyncMock(side_effect=call)

    tasks = Mock(
        claim=action("claim", task),
        assert_writable=action("guard"),
        mark_succeeded=action("succeeded"),
        mark_failed=action("failed"),
        schedule_retry=action("retry"),
        fail_queued_by_account=action("fail-account", 6),
        list_queued_tenants=action("ready", [task.equestrian_id]),
    )
    pages = Mock(reconcile_window=action("reconcile", 2))
    search = Mock(reconcile_window=action("search-reconcile", 3))
    job = ParseJob(task=task, access_token="TOKEN_SECRET")
    factory = Mock(create=action("job", job))

    async def ingest(**kwargs):
        events.append("ingest")
        task.pages_fetched += 4
        task.rows_fetched += 40
        task.rows_inserted += 30
        task.rows_updated += 5
        task.rows_skipped += 5

    ingestion = Mock(ingest=AsyncMock(side_effect=ingest))

    async def claim_next(*args, **kwargs):
        async with begin():
            return await tasks.claim(*args, **kwargs)

    dispatch = Mock(claim_next_for_account=claim_next, lifecycle_for_tenant=AsyncMock(return_value=object()))
    runner = TaskRunner(
        task_repository=tasks,
        dispatch_service=dispatch,
        pages_repository=pages,
        search_queries_repository=search,
        transaction=Mock(begin=begin),
        job_factory=factory,
        ingestion=ingestion,
        retry_policy=RetryPolicy(),
        lease_seconds=600,
        clock=lambda: now,
    )
    return SimpleNamespace(**locals())


async def run(env):
    return await env.runner.run_next_for_account(env.task.yandex_account_id, locked_by="worker")


async def test_success_commits_claim_before_job_and_reconciles_atomically(env, caplog):
    with caplog.at_level(logging.INFO):
        result = await run(env)
    assert result.has_more
    assert env.events == [
        "begin",
        "claim",
        "commit",
        "job",
        "ingest",
        "begin",
        "guard",
        "reconcile",
        "succeeded",
        "commit",
        "begin",
        "ready",
        "commit",
    ]
    env.tasks.claim.assert_awaited_once_with(env.task.yandex_account_id, locked_by="worker", lease_seconds=600)
    env.ingestion.ingest.assert_awaited_once_with(job=env.job, locked_by="worker")
    env.pages.reconcile_window.assert_awaited_once_with(
        equestrian_id=env.task.equestrian_id,
        date_from=env.task.date_from,
        date_to=env.task.date_to,
        parse_task_id=env.task.id,
    )
    env.tasks.mark_succeeded.assert_awaited_once_with(env.task.id, locked_by="worker", rows_deleted=2)
    for marker in ["Parse start", "Parse finish", "inserted=30", "updated=5", "skipped=5", "deleted=2", "pages=4"]:
        assert marker in caplog.text
    assert "TOKEN_SECRET" not in caplog.text


async def test_search_uses_kind_repository(env):
    env.task.kind = ParseKind.SEARCH_QUERIES
    await run(env)
    env.pages.reconcile_window.assert_not_awaited()
    env.search.reconcile_window.assert_awaited_once()


async def test_no_claim_quiet_exit(env):
    env.tasks.claim.side_effect = None
    env.tasks.claim.return_value = None
    assert not (await run(env)).has_more
    env.factory.create.assert_not_awaited()
    env.tasks.list_queued_tenants.assert_not_awaited()


@pytest.mark.parametrize("attempts,delay", [(0, 60), (1, 240)])
async def test_retry_attempt_count_backoff_and_no_reconciliation(env, attempts, delay):
    env.task.attempts = attempts
    env.ingestion.ingest.side_effect = YandexClientException(503, category="http")
    await run(env)
    env.tasks.schedule_retry.assert_awaited_once_with(
        env.task.id,
        locked_by="worker",
        error_code=ParseErrorCode.PROVIDER_UNAVAILABLE,
        error_status=503,
        next_attempt_at=env.now + timedelta(seconds=delay),
        lifecycle=env.dispatch.lifecycle_for_tenant.return_value,
    )
    env.pages.reconcile_window.assert_not_awaited()
    env.tasks.mark_failed.assert_not_awaited()
    env.tasks.fail_queued_by_account.assert_not_awaited()


async def test_exhausted_attempt_fails(env):
    env.task.attempts = 2
    env.ingestion.ingest.side_effect = YandexClientException(429, category="http")
    await run(env)
    # Repository decides exhausted-vs-cancelled under the lifecycle/lease fence.
    env.tasks.schedule_retry.assert_awaited_once()
    assert env.tasks.schedule_retry.await_args.kwargs["error_code"] == ParseErrorCode.PROVIDER_RATE_LIMITED
    assert env.tasks.schedule_retry.await_args.kwargs["error_status"] == 429
    env.tasks.mark_failed.assert_not_awaited()


@pytest.mark.parametrize("phase", ["factory", "ingest"])
async def test_credentials_invalid_fail_fast_and_logs_safe(env, caplog, phase):
    marker = "TOKEN_SECRET CIPHERTEXT_SECRET PHRASE_SECRET https://secret.example"
    if phase == "factory":
        error = ParseExecutionError(ParseErrorCode.CREDENTIALS_INVALID)
        error.__cause__ = ValueError(marker)
        env.factory.create.side_effect = error
    else:
        error = YandexClientException(403, marker, marker, category="http")
        error.__cause__ = RuntimeError(marker)
        env.ingestion.ingest.side_effect = error
    with caplog.at_level(logging.INFO):
        await run(env)
    assert "credentials_invalid" in caplog.text
    for secret in ["TOKEN_SECRET", "CIPHERTEXT_SECRET", "PHRASE_SECRET", "https://secret.example", "Traceback"]:
        assert secret not in caplog.text
    assert env.events.index("failed") < env.events.index("fail-account") < env.events.index("ready")
    env.tasks.fail_queued_by_account.assert_awaited_once_with(
        env.task.yandex_account_id,
        error_code=ParseErrorCode.CREDENTIALS_INVALID,
        error_status=None if phase == "factory" else 403,
    )
    env.pages.reconcile_window.assert_not_awaited()


@pytest.mark.parametrize(
    "code",
    [
        ParseErrorCode.BINDING_CHANGED,
        ParseErrorCode.CREDENTIALS_UNAVAILABLE,
        ParseErrorCode.PROVIDER_QUERY_ERROR,
        ParseErrorCode.PROVIDER_RESPONSE_INVALID,
        ParseErrorCode.SEO_REJECTED,
    ],
)
async def test_permanent_failure_does_not_fail_account(env, code):
    env.factory.create.side_effect = ParseExecutionError(code)
    await run(env)
    env.tasks.mark_failed.assert_awaited_once()
    env.tasks.schedule_retry.assert_not_awaited()
    env.tasks.fail_queued_by_account.assert_not_awaited()
    env.ingestion.ingest.assert_not_awaited()


@pytest.mark.parametrize("phase", ["ingest", "reconcile", "succeeded", "failed", "retry"])
async def test_stale_worker_never_transitions_or_dispatches(env, phase):
    if phase == "ingest":
        env.ingestion.ingest.side_effect = LeaseLostError()
    elif phase == "reconcile":
        env.pages.reconcile_window.side_effect = LeaseLostError()
    elif phase == "succeeded":
        env.tasks.mark_succeeded.side_effect = LeaseLostError()
    else:
        env.ingestion.ingest.side_effect = YandexClientException(403 if phase == "failed" else 503)
        getattr(env.tasks, "mark_failed" if phase == "failed" else "schedule_retry").side_effect = LeaseLostError()
    assert not (await run(env)).has_more
    env.tasks.fail_queued_by_account.assert_not_awaited()
    env.tasks.list_queued_tenants.assert_not_awaited()
    if phase not in {"failed", "retry"}:
        env.tasks.mark_failed.assert_not_awaited()
        env.tasks.schedule_retry.assert_not_awaited()
    if phase != "ingest":
        assert env.events[-1] == "rollback"


async def test_reconcile_storage_failure_rolls_back_and_retries(env):
    env.tasks.mark_succeeded.side_effect = RuntimeError("database secret")
    await run(env)
    assert env.events.index("reconcile") < env.events.index("rollback") < env.events.index("retry")
    assert env.tasks.schedule_retry.call_args.kwargs["error_code"] == "storage_error"


async def test_unknown_failure_retry_without_secret_logging(env, caplog):
    env.ingestion.ingest.side_effect = RuntimeError("TOKEN_SECRET CIPHERTEXT_SECRET PHRASE_SECRET")
    with caplog.at_level(logging.INFO):
        await run(env)
    assert "unexpected" in caplog.text and "status=retry_resolved" in caplog.text
    assert "SECRET" not in caplog.text


async def test_no_more_ready_work(env):
    env.tasks.list_queued_tenants.side_effect = None
    env.tasks.list_queued_tenants.return_value = []
    assert not (await run(env)).has_more


async def test_claim_storage_failure_propagates_before_provider(env):
    env.tasks.claim.side_effect = RuntimeError()
    with pytest.raises(RuntimeError):
        await run(env)
    assert env.events[-1] == "rollback"
    env.factory.create.assert_not_awaited()


async def test_error_transition_storage_failure_propagates(env):
    env.ingestion.ingest.side_effect = YandexClientException(503)
    env.tasks.schedule_retry.side_effect = RuntimeError()
    with pytest.raises(RuntimeError):
        await run(env)
    env.tasks.list_queued_tenants.assert_not_awaited()


async def test_error_logs_include_counts_from_already_committed_pages(env, caplog):
    async def ingest(**kwargs):
        env.task.pages_fetched = 1
        env.task.rows_fetched = 10
        env.task.rows_inserted = 8
        env.task.rows_skipped = 2
        raise YandexClientException(503)

    env.ingestion.ingest.side_effect = ingest
    with caplog.at_level(logging.INFO):
        await run(env)
    for marker in ["status=retry_resolved", "pages=1", "fetched=10", "inserted=8", "skipped=2", "deleted=0"]:
        assert marker in caplog.text


async def test_ut_d_05_guard_loss_prevents_reconcile_and_terminal_transition(env):
    env.tasks.assert_writable.side_effect = LeaseLostError()
    assert not (await run(env)).has_more
    assert env.events[-1] == "rollback"
    env.pages.reconcile_window.assert_not_awaited()
    env.tasks.mark_succeeded.assert_not_awaited()
    env.tasks.schedule_retry.assert_not_awaited()
    env.tasks.mark_failed.assert_not_awaited()
    env.tasks.list_queued_tenants.assert_not_awaited()


async def test_retry_lifecycle_outage_leaves_running_for_expiry_recovery(env):
    env.ingestion.ingest.side_effect = TimeoutError()
    env.dispatch.lifecycle_for_tenant.return_value = None
    assert not (await run(env)).has_more
    env.tasks.schedule_retry.assert_not_awaited()
    env.tasks.mark_failed.assert_not_awaited()


@pytest.mark.parametrize(
    "mode,expected_outcome",
    [
        ("completed", "outcome=completed"),
        ("waiting", "outcome=waiting"),
        ("failed", "outcome=failed"),
        ("skipped", "outcome=skipped"),
        ("retry_deferred", "outcome=waiting"),
    ],
)
async def test_dc03_dc04_runner_correlation_logs_and_no_secrets(env, caplog, mode, expected_outcome):
    job_id = uuid4()
    env.tasks.get_run_job_id = AsyncMock(return_value=job_id)
    peer_url = "https://api-metrika.yandex.net/stat/v1/data?oauth=TOKEN_SECRET"
    if mode == "waiting":
        env.ingestion.ingest.side_effect = YandexClientException(503, peer_url, "TOKEN_SECRET", category="http")
    elif mode == "failed":
        env.ingestion.ingest.side_effect = YandexClientException(403, peer_url, "TOKEN_SECRET", category="http")
    elif mode == "skipped":
        env.ingestion.ingest.side_effect = LeaseLostError()
    elif mode == "retry_deferred":
        env.ingestion.ingest.side_effect = TimeoutError(f"{peer_url} {env.task.yandex_account_id}")
        env.dispatch.lifecycle_for_tenant.return_value = None

    with caplog.at_level(logging.INFO):
        await run(env)

    assert f"job_id={job_id}" in caplog.text
    assert f"run_id={env.task.run_id}" in caplog.text
    assert f"task_id={env.task.id}" in caplog.text
    assert expected_outcome in caplog.text
    for forbidden in (
        str(env.task.yandex_account_id),
        "TOKEN_SECRET",
        peer_url,
        "Traceback",
    ):
        assert forbidden not in caplog.text


async def test_dc03_runner_job_id_lookup_failure_does_not_fail_task(env, caplog):
    env.tasks.get_run_job_id = AsyncMock(side_effect=RuntimeError("db lookup secret"))
    with caplog.at_level(logging.INFO):
        result = await run(env)
    assert result.has_more
    assert "outcome=completed" in caplog.text
    assert "job_id=None" in caplog.text
    assert "db lookup secret" not in caplog.text


async def test_runner_records_lease_checkpoint_completion_and_ignores_recorder_errors(env):
    recorded = []

    class Recorder:
        def record_progress(self, *, kind, task_kind, active_task, lease_seconds=None):
            recorded.append((kind, task_kind, active_task, lease_seconds))
            if kind == "checkpoint":
                raise RuntimeError("redis-telemetry-outage")

    runner = TaskRunner(
        task_repository=env.tasks,
        dispatch_service=env.dispatch,
        pages_repository=env.pages,
        search_queries_repository=env.search,
        transaction=env.runner._transaction,
        job_factory=env.factory,
        ingestion=env.ingestion,
        retry_policy=RetryPolicy(),
        lease_seconds=600,
        clock=env.runner._clock,
        progress_recorder=Recorder(),
    )
    result = await runner.run_next_for_account(env.task.yandex_account_id, locked_by="worker")
    assert result.has_more
    assert recorded == [
        ("lease", "parse", True, 600),
        ("checkpoint", "parse", True, 600),
        ("completion", "parse", False, None),
    ]
