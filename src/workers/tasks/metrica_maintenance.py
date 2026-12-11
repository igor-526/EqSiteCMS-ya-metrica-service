"""Disposable wakeups only. Beat recovers signals from PostgreSQL."""

import asyncio
import logging
from collections.abc import Callable
from uuid import UUID, uuid4

from celery import shared_task  # type: ignore[import-untyped]

from clients.runtime_metrics import resolve_worker_progress_recorder
from containers.application import create_parse_services, service_graph_scope
from settings import settings
from utils.database import worker_session
from workers.dispatch_guard import run_periodic_dispatch

logger = logging.getLogger(__name__)


def _record_maintenance_progress(app: object, *, kind: str, task_kind: str, active_task: bool) -> None:
    recorder = resolve_worker_progress_recorder(app)
    if recorder is not None:
        recorder.record_progress(kind=kind, task_kind=task_kind, active_task=active_task)  # type: ignore[arg-type]


async def _tick(tenant: UUID, *, merge: bool = False) -> str:
    if not settings.maintenance_runtime_enabled:
        return "disabled"
    async with worker_session() as session:
        with service_graph_scope(create_parse_services(session)) as graph:
            handler = graph.merge_worker_service() if merge else graph.cleanup_worker_service()
            if handler is None:
                logger.warning("Merge handler unavailable; durable barrier retained")
                return "unavailable"
            return await handler.tick(tenant, owner=uuid4())


async def _dispatch_maintenance(ensure_active: Callable[[], None]) -> None:
    if not settings.maintenance_runtime_enabled:
        return
    ensure_active()
    async with worker_session() as session:
        with service_graph_scope(create_parse_services(session)) as graph:
            await graph.maintenance_dispatch_service().dispatch_ready(
                limit=settings.maintenance_dispatch_limit, ensure_active=ensure_active
            )


async def _replay_intents(ensure_active: Callable[[], None]) -> None:
    if not settings.maintenance_runtime_enabled:
        return
    ensure_active()
    async with worker_session() as session:
        with service_graph_scope(create_parse_services(session)) as graph:
            await graph.parse_intent_replay_service().replay_ready(
                limit=settings.maintenance_dispatch_limit, ensure_active=ensure_active
            )


@shared_task(bind=True, name="metrica.cleanup_tick", queue="ya_metrica_cleanup")
def cleanup_tick(self, tenant: str) -> str:
    _record_maintenance_progress(self.app, kind="lease", task_kind="cleanup", active_task=True)
    result = asyncio.run(_tick(UUID(tenant)))
    _record_maintenance_progress(self.app, kind="completion", task_kind="cleanup", active_task=False)
    return result


@shared_task(bind=True, name="metrica.merge_tick", queue="ya_metrica_merge")
def merge_tick(self, tenant: str) -> str:
    _record_maintenance_progress(self.app, kind="lease", task_kind="merge", active_task=True)
    result = asyncio.run(_tick(UUID(tenant), merge=True))
    _record_maintenance_progress(self.app, kind="completion", task_kind="merge", active_task=False)
    return result


@shared_task(bind=True, name="metrica.dispatch_maintenance", queue="ya_metrica")
def dispatch_maintenance(self) -> None:
    if not settings.maintenance_runtime_enabled:
        return
    if asyncio.run(run_periodic_dispatch(self.app, "dispatch_maintenance", _dispatch_maintenance)):
        _record_maintenance_progress(self.app, kind="completion", task_kind="dispatch", active_task=False)


@shared_task(bind=True, name="metrica.replay_intents", queue="ya_metrica")
def replay_intents(self) -> None:
    if not settings.maintenance_runtime_enabled:
        return
    if asyncio.run(run_periodic_dispatch(self.app, "replay_intents", _replay_intents)):
        _record_maintenance_progress(self.app, kind="completion", task_kind="replay", active_task=False)
