import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.config import get_settings
from core.shared.db import get_db_session
from core.shared.logging import configure_logging, get_trace_id, set_trace_id

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info("core-api starting up")
    yield
    logger.info("core-api shutting down")


app = FastAPI(
    title="stock-market-msa core-api",
    version="0.1.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def trace_id_middleware(
    request: Request,
    call_next: Callable[[Request], Awaitable[Response]],
) -> Response:
    incoming = request.headers.get("X-Trace-ID") or str(uuid4())
    set_trace_id(incoming)
    response = await call_next(request)
    response.headers["X-Trace-ID"] = incoming
    return response


@app.get("/v1/health/pipeline")
async def health_pipeline(
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> JSONResponse:
    try:
        await session.execute(text("SELECT 1"))
        db_status = "ok"
        status_code = 200
    except Exception as exc:
        logger.exception("Database health check failed")
        db_status = f"error: {type(exc).__name__}"
        status_code = 503

    payload: dict[str, Any] = {
        "status": "ok" if db_status == "ok" else "degraded",
        "db": db_status,
        "trace_id": get_trace_id(),
    }
    return JSONResponse(status_code=status_code, content=payload)
