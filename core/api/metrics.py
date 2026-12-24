"""Zero-dependency Prometheus text exposition metrics for core-api."""

import threading
from collections import defaultdict

from fastapi import APIRouter, Depends, Response
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.db import get_db_session
from core.shared.models import DlqEvent, RawIngestQueue, SourcePollStatus

router = APIRouter(tags=["metrics"])

_LOCK = threading.Lock()
_REQUEST_COUNTS: dict[tuple[str, str, int], int] = defaultdict(int)
_REQUEST_DURATION_SUM: dict[tuple[str, str], float] = defaultdict(float)
_REQUEST_DURATION_COUNT: dict[tuple[str, str], int] = defaultdict(int)

_STATUS_TO_NUM = {"OK": 1, "PARTIAL": 0, "FAILED": -1}


def record_http_metric(method: str, route: str, status_code: int, duration_sec: float) -> None:
    with _LOCK:
        _REQUEST_COUNTS[(method, route, status_code)] += 1
        _REQUEST_DURATION_SUM[(method, route)] += duration_sec
        _REQUEST_DURATION_COUNT[(method, route)] += 1


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


@router.get("/metrics")
async def prometheus_metrics(
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> Response:
    lines: list[str] = []

    with _LOCK:
        counts_copy = dict(_REQUEST_COUNTS)
        sum_copy = dict(_REQUEST_DURATION_SUM)
        cnt_copy = dict(_REQUEST_DURATION_COUNT)

    lines.append("# HELP stock_intel_http_requests_total Total HTTP requests served.")
    lines.append("# TYPE stock_intel_http_requests_total counter")
    for (method, route, status), val in sorted(counts_copy.items()):
        lines.append(
            f'stock_intel_http_requests_total{{method="{_escape_label(method)}",'
            f'route="{_escape_label(route)}",status="{status}"}} {val}'
        )

    lines.append("# HELP stock_intel_http_request_duration_seconds_sum Cumulative request latency.")
    lines.append("# TYPE stock_intel_http_request_duration_seconds_sum counter")
    for (method, route), val in sorted(sum_copy.items()):
        lines.append(
            f'stock_intel_http_request_duration_seconds_sum{{method="{_escape_label(method)}",'
            f'route="{_escape_label(route)}"}} {val:.6f}'
        )

    lines.append("# HELP stock_intel_http_request_duration_seconds_count Latency sample count.")
    lines.append("# TYPE stock_intel_http_request_duration_seconds_count counter")
    for (method, route), val in sorted(cnt_copy.items()):
        lines.append(
            f'stock_intel_http_request_duration_seconds_count{{method="{_escape_label(method)}",'
            f'route="{_escape_label(route)}"}} {val}'
        )

    # Live DB operational gauges (graceful fallback if DB unavailable)
    try:
        queue_pending = int(
            await session.scalar(
                select(func.count(RawIngestQueue.id)).where(RawIngestQueue.status == "PENDING")
            )
            or 0
        )
        queue_failed = int(
            await session.scalar(
                select(func.count(RawIngestQueue.id)).where(RawIngestQueue.status == "FAILED")
            )
            or 0
        )
        dlq_unprocessed = int(
            await session.scalar(
                select(func.count(DlqEvent.id)).where(DlqEvent.reprocessed_at.is_(None))
            )
            or 0
        )
        avg_lag = await session.scalar(
            text("SELECT AVG(EXTRACT(EPOCH FROM (processed_at - ingested_at))) FROM market_events")
        )
        poll_rows = (await session.execute(select(SourcePollStatus))).scalars().all()

        lines.append("# HELP stock_intel_queue_pending Pending rows in raw_ingest_queue.")
        lines.append("# TYPE stock_intel_queue_pending gauge")
        lines.append(f"stock_intel_queue_pending {queue_pending}")

        lines.append("# HELP stock_intel_queue_failed Failed rows in raw_ingest_queue.")
        lines.append("# TYPE stock_intel_queue_failed gauge")
        lines.append(f"stock_intel_queue_failed {queue_failed}")

        lines.append("# HELP stock_intel_dlq_unprocessed Unprocessed rows in dlq_events.")
        lines.append("# TYPE stock_intel_dlq_unprocessed gauge")
        lines.append(f"stock_intel_dlq_unprocessed {dlq_unprocessed}")

        lines.append(
            "# HELP stock_intel_enrich_latency_avg_seconds Average enrich lag (processed-ingested)."
        )
        lines.append("# TYPE stock_intel_enrich_latency_avg_seconds gauge")
        lines.append(
            f"stock_intel_enrich_latency_avg_seconds {float(avg_lag):.4f}"
            if avg_lag is not None
            else "stock_intel_enrich_latency_avg_seconds 0"
        )

        lines.append(
            "# HELP stock_intel_source_status Source poll health (1=OK, 0=PARTIAL, -1=FAILED)."
        )
        lines.append("# TYPE stock_intel_source_status gauge")
        for row in sorted(poll_rows, key=lambda r: r.source):
            num = _STATUS_TO_NUM.get(row.last_status, -1)
            lines.append(f'stock_intel_source_status{{source="{_escape_label(row.source)}"}} {num}')
    except Exception:
        lines.append("# HELP stock_intel_db_metrics_error 1 if DB gauge scrape failed.")
        lines.append("# TYPE stock_intel_db_metrics_error gauge")
        lines.append("stock_intel_db_metrics_error 1")

    body = "\n".join(lines) + "\n"
    return Response(content=body, media_type="text/plain; version=0.0.4; charset=utf-8")
