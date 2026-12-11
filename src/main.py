import asyncio
import logging
from contextlib import asynccontextmanager
from weakref import WeakKeyDictionary

from fastapi import APIRouter, FastAPI, Request
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse
from nats.js.errors import BadRequestError
from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from api import metrica_tasks_router, page_stats_router, yandex_metrica, yandex_metrica_router
from api.metrica_tasks import InvalidMetricaTaskSelector
from api.runtime_health import router as runtime_health_router
from api.search_query_stats import router as search_query_stats_router
from clients.nats.client import NatsJetstreamClient
from clients.nats.consumers.parse_run import ParseRunConsumer
from clients.nats.maintenance_result_publisher import MaintenanceResultPublisher
from containers import services_container
from containers.application import (
    create_maintenance_consumers,
    create_runtime_health_service,
    create_runtime_metrics_service,
    maintenance_nats_client_provider,
    nats_client_provider,
    parse_run_consumer_provider,
    settings_container,
)
from core.exceptions import AppError
from core.protocols.runtime_health import ApiNatsTelemetrySnapshot
from settings import settings
from utils.configure_sentry import configure_sentry
from utils.database import close_database
from workers.maintenance_runtime import relay_results, supervise_maintenance

configure_sentry()
_NATS_ERROR_COUNTS: WeakKeyDictionary[object, int] = WeakKeyDictionary()


async def supervise_nats(client: NatsJetstreamClient, consumer: ParseRunConsumer) -> None:
    backoff = 1.0
    while True:
        try:
            await client.connect()
            await client.setup()
            await consumer.start()
            backoff = 1.0
            await consumer.wait()
        except asyncio.CancelledError:
            raise
        except BadRequestError:
            # Incompatible durable configuration is not a deployment race.
            logger.error("NATS consumer configuration rejected; supervisor stopped")
            return
        except Exception as error:
            _NATS_ERROR_COUNTS[client.error_policy] = _NATS_ERROR_COUNTS.get(client.error_policy, 0) + 1
            await client.error_policy.on_error(error)
        finally:
            try:
                await consumer.stop()
            finally:
                try:
                    await client.close()
                except Exception:
                    logger.warning("NATS transport already unavailable")
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 30.0)


@asynccontextmanager
async def lifespan(application: FastAPI):
    parse_client = nats_client_provider()
    parse_consumer = parse_run_consumer_provider()
    task = asyncio.create_task(supervise_nats(parse_client, parse_consumer), name="metrica-nats-supervisor")
    maintenance_task = None
    if settings.maintenance_runtime_enabled:
        client = maintenance_nats_client_provider()
        nats_settings = settings_container.nats_settings()
        consumers = create_maintenance_consumers(client, nats_settings)
        publisher = MaintenanceResultPublisher(client=client, settings=nats_settings)
        maintenance_task = asyncio.create_task(
            supervise_maintenance(
                client,
                consumers,
                lambda: relay_results(publisher, interval=settings.maintenance_relay_interval_seconds),
            ),
            name="metrica-maintenance-supervisor",
        )

    def consumer_ready() -> bool:
        if task.done() or not parse_client.is_connected or not parse_consumer.is_running:
            return False
        return maintenance_task is None or (
            not maintenance_task.done() and client.is_connected and all(consumer.is_running for consumer in consumers)
        )

    def nats_telemetry() -> ApiNatsTelemetrySnapshot:
        parse_policy = getattr(parse_client, "error_policy", None)
        parse_total = _NATS_ERROR_COUNTS.get(parse_policy, 0) if parse_policy is not None else 0
        parse_errors = max(parse_total, int(getattr(parse_policy, "consecutive_failures", 0)))
        maintenance_errors: int | None = None
        if maintenance_task is not None:
            maint_policy = getattr(client, "error_policy", None)
            maint_total = _NATS_ERROR_COUNTS.get(maint_policy, 0) if maint_policy is not None else 0
            maintenance_errors = max(maint_total, int(getattr(maint_policy, "consecutive_failures", 0)))
        return ApiNatsTelemetrySnapshot(
            source_up=True,
            parse_reconnect_errors=parse_errors,
            maintenance_reconnect_errors=maintenance_errors,
        )

    try:
        application.state.runtime_health = create_runtime_health_service(consumer_ready)
        application.state.runtime_metrics = create_runtime_metrics_service(nats_telemetry)
        yield
    finally:
        application.state.runtime_health = None
        application.state.runtime_metrics = None
        if maintenance_task is not None:
            maintenance_task.cancel()
            await asyncio.gather(maintenance_task, return_exceptions=True)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        finally:
            await close_database()


services_container.wire(
    modules=[yandex_metrica],
)


class SafeUnexpectedErrorMiddleware:
    """Handle HTTP failures after dependency unwinding, before server rethrow."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        response_started = False

        async def track_response(message: Message) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, receive, track_response)
        except Exception as exc:
            # Cancellation/BaseException propagate; never replace an existing response.
            if response_started:
                raise
            response = await unexpected_error_handler(Request(scope), exc)
            await response(scope, receive, send)


# Starlette debug mode bypasses the generic handler and exposes traceback/locals.
# This peer must keep safe error responses even when settings.debug is enabled.
app = FastAPI(title=settings.app_title, debug=False, lifespan=lifespan, redirect_slashes=False)
app.state.container = services_container
app.add_middleware(SafeUnexpectedErrorMiddleware)

router = APIRouter(prefix="/api")
router.include_router(yandex_metrica_router, prefix="/metrica", tags=["Yandex Metrica"])
router.include_router(page_stats_router, prefix="/metrica", tags=["Yandex Metrica"])
router.include_router(search_query_stats_router, prefix="/metrica", tags=["Yandex Metrica"])
router.include_router(metrica_tasks_router, prefix="/metrica", tags=["Yandex Metrica"])
app.include_router(router)
app.include_router(runtime_health_router)


@app.get("/health", tags=["Health"])
async def health() -> dict[str, str]:
    return {"status": "ok"}


logger = logging.getLogger(__name__)
SAFE_DETAILS = frozenset(
    {
        "Ошибка расшифровки токена",
        "Ошибка получения счётчиков Яндекс.Метрики",
        "Яндекс выдал некорректный ответ",
        "Некорректный диапазон дат",
        "Счётчик Яндекс.Метрики не привязан к конюшне",
        "Парсинг конюшни уже выполняется",
        "Не удалось получить данные интеграции Яндекс",
    }
)


@app.exception_handler(AppError)
async def app_error_handler(_: Request, exc: AppError) -> JSONResponse:
    logger.warning("Request failed: application")
    detail = exc.message if exc.message in SAFE_DETAILS else "Ошибка обработки запроса"
    return JSONResponse(status_code=400, content={"detail": detail})


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_: Request, exc: RequestValidationError) -> JSONResponse:
    # Never reflect input, ctx, or validator messages (which may contain secrets).
    detail = [{"loc": error["loc"], "type": error["type"]} for error in exc.errors()]
    return JSONResponse(status_code=400, content={"detail": detail})


@app.exception_handler(HTTPException)
async def http_error_handler(_: Request, exc: HTTPException) -> JSONResponse:
    logger.warning("Request failed: http status=%s", exc.status_code)
    return JSONResponse(status_code=400, content={"detail": "Ошибка HTTP-запроса"})


@app.exception_handler(ResponseValidationError)
async def unexpected_error_handler(_: Request, exc: Exception) -> JSONResponse:
    # No raw exception, request URL, body, or chained traceback in application logs.
    logger.error("Request failed: unexpected")
    return JSONResponse(status_code=400, content={"detail": "Ошибка обработки запроса"})


@app.exception_handler(InvalidMetricaTaskSelector)
async def metrica_task_selector_error_handler(_: Request, exc: InvalidMetricaTaskSelector) -> JSONResponse:
    return JSONResponse(status_code=401, content={"detail": "Некорректный selector конюшни"})
