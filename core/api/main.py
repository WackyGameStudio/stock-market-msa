import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from core.api.routers import briefings, entities, events, health, stocks
from core.api.schemas import ErrorResponse
from core.api.sse_hub import EventStreamHub
from core.shared.config import get_settings
from core.shared.db import _default_session_factory
from core.shared.logging import configure_logging, get_trace_id, set_trace_id

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    app.state.session_factory = _default_session_factory()

    sse_hub: EventStreamHub | None = None
    if os.getenv("DISABLE_SSE_LISTENER") != "1":
        sse_hub = EventStreamHub(settings.database_url)
        await sse_hub.start()
    app.state.sse_hub = sse_hub

    logger.info("core-api starting up")
    yield
    if sse_hub is not None:
        await sse_hub.stop()
    logger.info("core-api shutting down")


def create_app() -> FastAPI:
    application = FastAPI(
        title="stock-market-msa core-api",
        version="0.1.0",
        lifespan=lifespan,
    )
    # Default session_factory so ASGI test transports without lifespan still work.
    application.state.session_factory = _default_session_factory()
    application.state.sse_hub = None

    @application.middleware("http")
    async def trace_id_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        incoming = request.headers.get("X-Trace-ID") or str(uuid4())
        set_trace_id(incoming)
        response = await call_next(request)
        response.headers["X-Trace-ID"] = incoming
        return response

    @application.exception_handler(HTTPException)
    async def http_exception_handler(_: Request, exc: HTTPException) -> JSONResponse:
        body = ErrorResponse(detail=str(exc.detail), trace_id=get_trace_id())
        return JSONResponse(status_code=exc.status_code, content=body.model_dump())

    @application.exception_handler(Exception)
    async def unhandled_exception_handler(_: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled API exception: %s", type(exc).__name__)
        body = ErrorResponse(detail="Internal server error", trace_id=get_trace_id())
        return JSONResponse(status_code=500, content=body.model_dump())

    application.include_router(briefings.router)
    application.include_router(events.router)
    application.include_router(stocks.router)
    application.include_router(entities.router)
    application.include_router(health.router)
    return application


app = create_app()
