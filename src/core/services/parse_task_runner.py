import inspect
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from time import monotonic
from uuid import UUID

from core.entities.metrica_parse import ParseErrorCode, ParseKind
from core.protocols.repositories.metrica_parse import LeaseLostError, ParseTaskRepositoryProtocol
from core.protocols.repositories.metrica_stats import StatsRepositoryProtocol
from core.protocols.runtime_health import ProgressKind, WorkerProgressRecorderProtocol
from core.services.parse_dispatch_service import ParseDispatchService
from core.services.parse_enqueue_service import ParseTransactionProtocol
from core.services.parse_job_factory import ParseJobFactory
from core.services.parse_retry_policy import ParseExecutionError, RetryPolicy
from core.services.stat_ingestion_service import StatIngestionService

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RunOutcome:
    has_more: bool = False


class TaskRunner:
    """Per invocation/session, never a singleton with shared mutable session state."""

    def __init__(
        self,
        *,
        task_repository: ParseTaskRepositoryProtocol,
        dispatch_service: ParseDispatchService,
        pages_repository: StatsRepositoryProtocol,
        search_queries_repository: StatsRepositoryProtocol,
        transaction: ParseTransactionProtocol,
        job_factory: ParseJobFactory,
        ingestion: StatIngestionService,
        retry_policy: RetryPolicy,
        lease_seconds: int = 900,
        clock: Callable[[], datetime] | None = None,
        progress_recorder: WorkerProgressRecorderProtocol | None = None,
    ) -> None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be positive")
        self._dispatch = dispatch_service
        self._tasks = task_repository
        self._stats = {ParseKind.PAGES: pages_repository, ParseKind.SEARCH_QUERIES: search_queries_repository}
        self._transaction = transaction
        self._factory = job_factory
        self._ingestion = ingestion
        self._retry = retry_policy
        self._lease_seconds = lease_seconds
        self._clock = clock or (lambda: datetime.now(UTC))
        self._progress = progress_recorder

    def _record_progress(self, kind: ProgressKind, *, active_task: bool) -> None:
        if self._progress is None:
            return
        try:
            self._progress.record_progress(
                kind=kind,
                task_kind="parse",
                active_task=active_task,
                lease_seconds=self._lease_seconds if active_task else None,
            )
        except Exception:
            pass

    async def _resolve_job_id(self, run_id: UUID) -> UUID | None:
        getter = getattr(self._tasks, "get_run_job_id", None)
        if not inspect.iscoroutinefunction(getter):
            return None
        try:
            async with self._transaction.begin():
                job_id = await getter(run_id)
        except Exception:
            # Best-effort correlation lookup; never fail task execution or leak secrets.
            return None
        return job_id if isinstance(job_id, UUID) else None

    async def run_next_for_account(self, account_id: UUID, *, locked_by: str) -> RunOutcome:
        task = await self._dispatch.claim_next_for_account(
            account_id, locked_by=locked_by, lease_seconds=self._lease_seconds
        )
        if task is None:
            return RunOutcome()
        self._record_progress("lease", active_task=True)
        job_id = await self._resolve_job_id(task.run_id)
        started = monotonic()
        logger.info(
            "Parse start: outcome=running job_id=%s run_id=%s task_id=%s equestrian_id=%s kind=%s window=%s..%s "
            "attempt=%s",
            job_id,
            task.run_id,
            task.id,
            task.equestrian_id,
            task.kind,
            task.date_from,
            task.date_to,
            task.attempts + 1,
        )
        deleted = 0
        status = "failed"
        try:
            job = await self._factory.create(task=task)
            await self._ingestion.ingest(job=job, locked_by=locked_by)
            self._record_progress("checkpoint", active_task=True)
            try:
                async with self._transaction.begin():
                    await self._tasks.assert_writable(task.id, locked_by=locked_by)
                    deleted = await self._stats[task.kind].reconcile_window(
                        equestrian_id=task.equestrian_id,
                        date_from=task.date_from,
                        date_to=task.date_to,
                        parse_task_id=task.id,
                    )
                    await self._tasks.mark_succeeded(task.id, locked_by=locked_by, rows_deleted=deleted)
            except LeaseLostError:
                raise
            except Exception:
                raise ParseExecutionError(ParseErrorCode.STORAGE_ERROR) from None
            status = "succeeded"
        except LeaseLostError:
            # A stale worker MUST NOT change task state, reconcile, or fail queued work.
            logger.warning(
                "Parse lease lost: outcome=skipped job_id=%s run_id=%s task_id=%s equestrian_id=%s",
                job_id,
                task.run_id,
                task.id,
                task.equestrian_id,
            )
            self._record_progress("completion", active_task=False)
            return RunOutcome()
        except Exception as error:
            decision = self._retry.classify(error)
            status = "retry_resolved" if decision.retryable else "failed"
            error_outcome = "waiting" if status == "retry_resolved" else "failed"
            logger.warning(
                "Parse error: outcome=%s job_id=%s run_id=%s task_id=%s equestrian_id=%s "
                "error_code=%s error_status=%s",
                error_outcome,
                job_id,
                task.run_id,
                task.id,
                task.equestrian_id,
                decision.error_code,
                decision.error_status,
            )
            lifecycle = None
            if status == "retry_resolved":
                lifecycle = await self._dispatch.lifecycle_for_tenant(task.equestrian_id)
                if lifecycle is None:
                    logger.warning(
                        "Parse retry deferred: outcome=waiting job_id=%s run_id=%s task_id=%s equestrian_id=%s",
                        job_id,
                        task.run_id,
                        task.id,
                        task.equestrian_id,
                    )
                    self._record_progress("completion", active_task=False)
                    return RunOutcome()  # expiry recovery will repeat authoritative lookup
            try:
                async with self._transaction.begin():
                    if status == "retry_resolved":
                        delay = timedelta(seconds=self._retry.delay_seconds(task.attempts + 1))
                        next_attempt_at = self._clock() + delay
                        await self._tasks.schedule_retry(
                            task.id,
                            next_attempt_at=next_attempt_at,
                            lifecycle=lifecycle,
                            locked_by=locked_by,
                            error_code=decision.error_code,
                            error_status=decision.error_status,
                        )
                    else:
                        await self._tasks.mark_failed(
                            task.id,
                            locked_by=locked_by,
                            error_code=decision.error_code,
                            error_status=decision.error_status,
                        )
                        if decision.error_code == ParseErrorCode.CREDENTIALS_INVALID:
                            await self._tasks.fail_queued_by_account(
                                account_id, error_code=decision.error_code, error_status=decision.error_status
                            )
            except LeaseLostError:
                logger.warning(
                    "Parse lease lost: outcome=skipped job_id=%s run_id=%s task_id=%s equestrian_id=%s",
                    job_id,
                    task.run_id,
                    task.id,
                    task.equestrian_id,
                )
                self._record_progress("completion", active_task=False)
                return RunOutcome()
        finish_outcome = (
            "completed" if status == "succeeded" else ("waiting" if status == "retry_resolved" else "failed")
        )
        logger.info(
            "Parse finish: outcome=%s status=%s job_id=%s run_id=%s task_id=%s equestrian_id=%s pages=%s fetched=%s "
            "inserted=%s updated=%s skipped=%s deleted=%s duration=%.3f",
            finish_outcome,
            status,
            job_id,
            task.run_id,
            task.id,
            task.equestrian_id,
            task.pages_fetched,
            task.rows_fetched,
            task.rows_inserted,
            task.rows_updated,
            task.rows_skipped,
            deleted if status == "succeeded" else 0,
            monotonic() - started,
        )
        self._record_progress("completion", active_task=False)
        async with self._transaction.begin():
            tenants = await self._tasks.list_queued_tenants(account_id)
        return RunOutcome(has_more=bool(tenants))
