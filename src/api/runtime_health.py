from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response

from core.services.runtime_health import (
    RuntimeHealthService,
    RuntimeMetricsService,
    render_unavailable_prometheus,
)

router = APIRouter(tags=["Health"])


def get_runtime_health(request: Request) -> RuntimeHealthService | None:
    return getattr(request.app.state, "runtime_health", None)


def get_runtime_metrics(request: Request) -> RuntimeMetricsService | None:
    return getattr(request.app.state, "runtime_metrics", None)


@router.get("/ready")
async def ready(service: Annotated[RuntimeHealthService | None, Depends(get_runtime_health)]) -> JSONResponse:
    available = service is not None and await service.ready()
    return JSONResponse(
        status_code=200 if available else 503,
        content={"status": "ready" if available else "not_ready"},
    )


@router.get("/metrics")
async def metrics(service: Annotated[RuntimeMetricsService | None, Depends(get_runtime_metrics)]) -> Response:
    if service is None:
        payload, content_type = render_unavailable_prometheus()
    else:
        payload, content_type = await service.render_prometheus()
    return Response(content=payload, media_type=content_type, status_code=200)
