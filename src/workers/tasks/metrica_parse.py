import asyncio
import logging
from time import monotonic
from uuid import UUID, uuid4

from celery import shared_task  # type: ignore[import-untyped]
from kombu.exceptions import OperationalError as BrokerOperationalError  # type: ignore[import-untyped]
from sqlalchemy.exc import OperationalError

from clients.runtime_metrics import resolve_worker_progress_recorder
from containers.application import create_parse_services, service_graph_scope, services_container
from core.services.parse_dispatch_service import DispatchCursor
from settings import settings
from utils.database import worker_session
from workers.dispatch_guard import DispatchLease, run_periodic_dispatch

logger = logging.getLogger(__name__)
INFRASTRUCTURE_ERRORS = (OperationalError, ConnectionError, BrokerOperationalError)


def _record_task_progress(app: object, *, kind: str, task_kind: str, active_task: bool) -> None:
    recorder = resolve_worker_progress_recorder(app)
    if recorder is not None:
        recorder.record_progress(kind=kind, task_kind=task_kind, active_task=active_task)  # type: ignore[arg-type]


async def _process_account(account_id: UUID, locked_by: str, *, progress_recorder: object = None) -> None:
    async with worker_session() as session:
        with service_graph_scope(create_parse_services(session)) as services:
            if progress_recorder is not None and hasattr(services, "worker_progress_recorder"):
                services.worker_progress_recorder.override(progress_recorder)
            outcome = await services.task_runner().run_next_for_account(account_id, locked_by=locked_by)
    if outcome.has_more:
        await services_container.parse_dispatcher().dispatch_account(account_id)


async def _dispatch_ready(lease: DispatchLease) -> None:
    lease()
    recovery_after, queued_after = await lease.load_cursor()
    cursor = DispatchCursor(recovery_after=recovery_after, queued_after=queued_after)
    async with worker_session() as session:
        with service_graph_scope(create_parse_services(session)) as services:
            accounts = await services.parse_dispatch_service().collect_ready_accounts(
                limit=settings.parse_dispatch_limit, ensure_active=lease, cursor=cursor
            )
    dispatcher = services_container.parse_dispatcher()
    for account_id in accounts:
        lease()
        await dispatcher.dispatch_account(account_id)
    await lease.save_cursor(recovery_after=cursor.recovery_after, queued_after=cursor.queued_after)


@shared_task(
    bind=True, name="metrica.process_account", autoretry_for=INFRASTRUCTURE_ERRORS, max_retries=3, retry_backoff=True
)
def process_account(self, account_id: str) -> None:
    started = monotonic()
    recorder = resolve_worker_progress_recorder(self.app)
    asyncio.run(_process_account(UUID(account_id), locked_by=str(uuid4()), progress_recorder=recorder))
    _record_task_progress(self.app, kind="completion", task_kind="parse", active_task=False)
    logger.info(
        "Celery finish: task_id=%s task=%s status=completed duration=%.3f",
        self.request.id,
        self.name,
        monotonic() - started,
    )


@shared_task(
    bind=True, name="metrica.dispatch_ready", autoretry_for=INFRASTRUCTURE_ERRORS, max_retries=3, retry_backoff=True
)
def dispatch_ready(self) -> None:
    started = monotonic()
    if not asyncio.run(run_periodic_dispatch(self.app, "dispatch_ready", _dispatch_ready)):
        return
    _record_task_progress(self.app, kind="completion", task_kind="dispatch", active_task=False)
    logger.info(
        "Celery finish: task_id=%s task=%s status=completed duration=%.3f",
        self.request.id,
        self.name,
        monotonic() - started,
    )
