from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager

from dependency_injector import providers
from sqlalchemy.ext.asyncio import AsyncSession

from clients.nats.client import NatsJetstreamClient
from clients.nats.consumers.maintenance import MaintenanceConsumer
from clients.nats.consumers.parse_run import ParseRunConsumer
from clients.nats.handlers.maintenance import MaintenanceHandler
from clients.nats.handlers.parse_run import ParseRunHandler
from clients.runtime_health import RuntimeHealthAdapter
from clients.runtime_metrics import RuntimeMetricsCollector
from containers.clients import ClientsContainer
from containers.repositories import RepositoriesContainer
from containers.services import ServicesContainer
from containers.settings import SettingsContainer
from core.protocols.runtime_health import ApiNatsTelemetrySnapshot
from core.services.metrica_task_list_service import MetricaTaskListService
from core.services.runtime_health import RuntimeHealthService, RuntimeMetricsService
from repositories.metrica_task_list_repository import MetricaTaskListRepository
from settings import NatsSettings
from utils.database import async_engine, worker_session
from workers.app_factory import create_celery_app

settings_container = SettingsContainer()
clients_container = ClientsContainer(settings_container=settings_container)
repositories_container = RepositoriesContainer()
celery_app_provider = providers.Singleton(
    create_celery_app,
    settings=settings_container.celery_settings,
    interval=settings_container.app_settings.provided.parse_dispatch_interval_seconds,
    progress_ttl_seconds=settings_container.app_settings.provided.runtime_progress_ttl_seconds,
)
services_container = ServicesContainer(
    settings_container=settings_container,
    repositories_container=repositories_container,
    clients_container=clients_container,
    celery_app=celery_app_provider,
)


def create_parse_services(session: AsyncSession) -> ServicesContainer:
    """Fresh graph, without mutating process-global session providers."""
    repositories = RepositoriesContainer(session=providers.Object(session))
    return ServicesContainer(
        settings_container=settings_container,
        clients_container=clients_container,
        repositories_container=repositories,
        celery_app=celery_app_provider,
    )


@contextmanager
def service_graph_scope(graph: ServicesContainer) -> Iterator[ServicesContainer]:
    try:
        yield graph
    finally:
        for provider in graph.providers.values():
            provider.reset_override()
        graph.reset_override()


def create_runtime_health_service(consumer_ready: Callable[[], bool]) -> RuntimeHealthService:
    return RuntimeHealthService(
        dependencies=RuntimeHealthAdapter(
            engine=async_engine,
            redis_url=lambda: settings_container.celery_settings().celery_app_broker,
            consumer_ready=consumer_ready,
        )
    )


def create_runtime_metrics_service(
    nats_telemetry: Callable[[], ApiNatsTelemetrySnapshot],
    *,
    key_prefix: str = "",
) -> RuntimeMetricsService:
    return RuntimeMetricsService(
        collector=RuntimeMetricsCollector(
            redis_url=lambda: settings_container.celery_settings().celery_app_broker,
            nats_telemetry=nats_telemetry,
            key_prefix=key_prefix,
        ),
        stall_threshold_seconds=settings_container.app_settings().runtime_worker_stall_seconds,
    )


def create_page_stats_services(session: AsyncSession) -> ServicesContainer:
    """Request-local read graph; unrelated clients and workers stay lazy."""
    repositories = RepositoriesContainer(session=providers.Object(session))
    return ServicesContainer(repositories_container=repositories)


def create_metrica_task_list_service(session: AsyncSession) -> MetricaTaskListService:
    """Request-local read graph; no global provider overrides or write hooks."""
    return MetricaTaskListService(repository=MetricaTaskListRepository(session))


def create_search_query_stats_services(session: AsyncSession) -> ServicesContainer:
    """Request-local query read graph; no workers, external clients or commits."""
    repositories = RepositoriesContainer(session=providers.Object(session))
    return ServicesContainer(repositories_container=repositories)


class DeliveryParseRunHandler:
    """DI boundary: each delivery owns a fresh session and service graph."""

    async def handle(self, *, payload: bytes, headers: Mapping[str, str] | None, subject: str) -> None:
        async with worker_session() as session:
            with service_graph_scope(create_parse_services(session)) as graph:
                handler = ParseRunHandler(service=graph.parse_enqueue_service())
                await handler.handle(payload=payload, headers=headers, subject=subject)


nats_client_provider = providers.Singleton(NatsJetstreamClient, settings=settings_container.nats_settings)
parse_run_handler_provider = providers.Factory(DeliveryParseRunHandler)
parse_run_consumer_provider = providers.Singleton(
    ParseRunConsumer,
    client=nats_client_provider,
    settings=settings_container.nats_settings,
    handler=parse_run_handler_provider,
)


class DeliveryMaintenanceHandler:
    """Fresh session per delivery; service commits inbox+ledger before return."""

    def __init__(self, *, consumer: str) -> None:
        self._consumer = consumer

    async def handle(self, *, payload: bytes, headers: Mapping[str, str] | None, subject: str) -> None:
        async with worker_session() as session:
            repositories = RepositoriesContainer(session=providers.Object(session))
            with service_graph_scope(ServicesContainer(repositories_container=repositories)) as graph:
                handler = MaintenanceHandler(service=graph.maintenance_delivery_service(), consumer=self._consumer)
                await handler.handle(payload=payload, headers=headers, subject=subject)


def create_maintenance_consumers(client: NatsJetstreamClient, settings: NatsSettings) -> list[MaintenanceConsumer]:
    """Lazy factory; only the opt-in supervised runtime instantiates consumers."""
    return [
        MaintenanceConsumer(
            client=client, settings=settings, route=route, handler=DeliveryMaintenanceHandler(consumer=route[2])
        )
        for route in client.maintenance_routes()
    ]


# Dedicated connection: maintenance reconnect/shutdown cannot close the parse transport.
maintenance_nats_client_provider = providers.Singleton(NatsJetstreamClient, settings=settings_container.nats_settings)
