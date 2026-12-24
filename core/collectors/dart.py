import argparse
import asyncio
import logging
from datetime import datetime
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.source_status import CollectionMetrics, record_source_poll_status
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging, set_trace_id

logger = logging.getLogger(__name__)

DART_LIST_URL = "https://opendart.fss.or.kr/api/list.json"
KST = ZoneInfo("Asia/Seoul")
DEFAULT_PAGE_COUNT = 100
MAX_PAGES = 50


class DartApiError(RuntimeError):
    """Raised when OpenDART returns a non-success status code."""


async def fetch_dart_disclosures(
    client: httpx.AsyncClient,
    api_key: str,
    target_date: str,
    *,
    page_count: int = DEFAULT_PAGE_COUNT,
    max_pages: int = MAX_PAGES,
) -> list[dict[str, Any]]:
    """Fetch all disclosures for a given KST date (YYYYMMDD) from OpenDART."""
    if not api_key:
        raise ValueError("OPENDART_API_KEY is required to poll OpenDART")

    items: list[dict[str, Any]] = []
    for page_no in range(1, max_pages + 1):
        params = {
            "crtfc_key": api_key,
            "bgn_de": target_date,
            "end_de": target_date,
            "page_no": str(page_no),
            "page_count": str(page_count),
        }
        response = await client.get(DART_LIST_URL, params=params, timeout=15.0)
        response.raise_for_status()
        data = response.json()

        status = str(data.get("status", ""))
        if status == "013":
            # 013: no data found for the given query
            break
        if status != "000":
            message = data.get("message", "unknown OpenDART error")
            raise DartApiError(f"OpenDART error status={status}: {message}")

        page_items = data.get("list") or []
        items.extend(item for item in page_items if isinstance(item, dict))

        total_page = int(data.get("total_page") or 1)
        if page_no >= total_page:
            break

    return items


def build_dart_records(items: list[dict[str, Any]]) -> list[RawQueueRecord]:
    records: list[RawQueueRecord] = []
    for item in items:
        rcept_no = str(item.get("rcept_no") or "").strip()
        if not rcept_no:
            continue
        records.append(
            RawQueueRecord(
                source="dart",
                source_event_id=rcept_no,
                payload_json=item,
                trace_id=uuid4(),
            )
        )
    return records


async def poll_once(
    session: AsyncSession,
    client: httpx.AsyncClient,
    *,
    api_key: str | None = None,
    target_date: str | None = None,
) -> int:
    settings = get_settings()
    key = api_key if api_key is not None else settings.opendart_api_key
    date_str = target_date or datetime.now(tz=KST).strftime("%Y%m%d")
    trace_id = str(uuid4())
    set_trace_id(trace_id)

    try:
        items = await fetch_dart_disclosures(client, key, date_str)
    except Exception as exc:
        await record_source_poll_status(
            session,
            "dart",
            CollectionMetrics(
                requests_total=1,
                requests_succeeded=0,
                requests_failed=1,
                source_items_returned=0,
                rows_inserted=0,
                last_error=f"{type(exc).__name__}: {exc}"[:500],
            ),
        )
        await session.commit()
        raise

    records = build_dart_records(items)
    inserted = await enqueue_raw_events(session, records)
    await record_source_poll_status(
        session,
        "dart",
        CollectionMetrics(
            requests_total=1,
            requests_succeeded=1,
            requests_failed=0,
            source_items_returned=len(items),
            rows_inserted=inserted,
        ),
    )
    await session.commit()

    logger.info(
        "collector-dart poll complete",
        extra={
            "target_date": date_str,
            "fetched": len(items),
            "queued_new": inserted,
        },
    )
    return inserted


async def run(*, once: bool = False, target_date: str | None = None) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)

    try:
        async with httpx.AsyncClient(headers={"User-Agent": "stock-market-msa/0.1"}) as client:
            while True:
                try:
                    async with factory() as session:
                        await poll_once(session, client, target_date=target_date)
                except Exception:
                    logger.exception("collector-dart poll failed")
                    if once:
                        raise
                if once:
                    break
                await asyncio.sleep(settings.dart_poll_interval_seconds)
    finally:
        await engine.dispose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="OpenDART real-time disclosure collector")
    parser.add_argument("--once", action="store_true", help="Run a single poll cycle and exit")
    parser.add_argument(
        "--date",
        dest="target_date",
        default=None,
        help="Target KST date in YYYYMMDD format (defaults to today)",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    asyncio.run(run(once=args.once, target_date=args.target_date))


if __name__ == "__main__":
    main()
