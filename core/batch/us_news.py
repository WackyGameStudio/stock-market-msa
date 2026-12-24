import hashlib
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from uuid import uuid4

import feedparser
import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.source_status import (
    BatchJobResult,
    CollectionMetrics,
    SourceCollectionError,
    record_source_poll_status,
)
from core.collectors.kr_news import canonicalize_url
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.config import get_settings

logger = logging.getLogger(__name__)

FINNHUB_QUOTE_URL = "https://finnhub.io/api/v1/quote"
FINNHUB_NEWS_URL = "https://finnhub.io/api/v1/news"

# Free-tier ETF proxies for SPX/NDX/SOX indices
DEFAULT_MACRO_PROXIES: tuple[tuple[str, str], ...] = (
    ("SPY", "S&P 500 ETF Proxy"),
    ("QQQ", "Nasdaq 100 ETF Proxy"),
    ("SOXX", "PHLX Semiconductor ETF Proxy"),
)


@dataclass(frozen=True, slots=True)
class UsRssFeedSpec:
    name: str
    url: str


DEFAULT_US_RSS_FEEDS: tuple[UsRssFeedSpec, ...] = (
    UsRssFeedSpec(
        name="cnbc_markets",
        url="https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=15839069",
    ),
    UsRssFeedSpec(
        name="marketwatch_top",
        url="https://feeds.marketwatch.com/marketwatch/topstories/",
    ),
)


async def fetch_us_macro_snapshot(
    client: httpx.AsyncClient,
    *,
    api_key: str,
    proxies: Sequence[tuple[str, str]] = DEFAULT_MACRO_PROXIES,
) -> dict[str, Any]:
    """Fetch ETF proxy quotes from Finnhub with per-symbol graceful fallback."""
    snapshot: dict[str, Any] = {
        "as_of": datetime.now(tz=UTC).isoformat(),
        "symbols": {},
    }
    for symbol, label in proxies:
        if not api_key:
            snapshot["symbols"][symbol] = {"label": label, "status": "api_key_missing"}
            continue
        try:
            resp = await client.get(
                FINNHUB_QUOTE_URL,
                params={"symbol": symbol, "token": api_key},
                timeout=10.0,
            )
            resp.raise_for_status()
            data = resp.json()
            snapshot["symbols"][symbol] = {
                "label": label,
                "status": "ok",
                "price": data.get("c"),
                "change": data.get("d"),
                "change_pct": data.get("dp"),
                "prev_close": data.get("pc"),
            }
        except Exception as exc:
            logger.warning(
                "Finnhub macro proxy fetch failed; marking unavailable",
                extra={"symbol": symbol, "error": type(exc).__name__},
            )
            snapshot["symbols"][symbol] = {
                "label": label,
                "status": "unavailable",
                "error": type(exc).__name__,
            }
    return snapshot


def parse_us_rss_feed(feed: UsRssFeedSpec, xml_text: str) -> list[RawQueueRecord]:
    parsed = feedparser.parse(xml_text)
    records: list[RawQueueRecord] = []
    for entry in parsed.entries or []:
        title = str(entry.get("title") or "").strip()
        if not title:
            continue
        link = str(entry.get("link") or "").strip()
        canonical_url = canonicalize_url(link) or link
        guid = str(entry.get("id") or entry.get("guid") or "").strip()
        published_raw = str(entry.get("published") or entry.get("updated") or "").strip()
        published_iso: str | None = None
        if published_raw:
            try:
                dt = parsedate_to_datetime(published_raw)
                dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
                published_iso = dt.isoformat()
            except (TypeError, ValueError):
                published_iso = None

        event_id = hashlib.sha256(
            (canonical_url or f"{feed.name}|{guid}|{title}").encode()
        ).hexdigest()
        records.append(
            RawQueueRecord(
                source="us_news",
                source_event_id=event_id,
                payload_json={
                    "provider": "rss",
                    "feed_name": feed.name,
                    "title": title,
                    "summary": str(entry.get("summary") or entry.get("description") or "").strip(),
                    "link": link,
                    "canonical_url": canonical_url,
                    "published": published_raw,
                    "published_iso": published_iso,
                    "guid": guid,
                    "license_note": "rss_metadata_only",
                },
                trace_id=uuid4(),
            )
        )
    return records


async def fetch_us_news_with_metrics(
    client: httpx.AsyncClient,
    *,
    api_key: str,
    feeds: Sequence[UsRssFeedSpec] = DEFAULT_US_RSS_FEEDS,
) -> tuple[list[RawQueueRecord], CollectionMetrics]:
    records: list[RawQueueRecord] = []
    requests_total = len(feeds) + (1 if api_key else 0)
    requests_succeeded = 0
    requests_failed = 0
    last_error: str | None = None

    if api_key:
        try:
            resp = await client.get(
                FINNHUB_NEWS_URL,
                params={"category": "general", "token": api_key},
                timeout=12.0,
            )
            resp.raise_for_status()
            for item in resp.json() or []:
                if not isinstance(item, dict):
                    continue
                headline = str(item.get("headline") or "").strip()
                item_id = str(item.get("id") or "").strip()
                if not headline or not item_id:
                    continue
                payload = dict(item)
                payload["provider"] = "finnhub"
                payload["license_note"] = "finnhub_metadata_only"
                records.append(
                    RawQueueRecord(
                        source="us_news",
                        source_event_id=item_id,
                        payload_json=payload,
                        trace_id=uuid4(),
                    )
                )
            requests_succeeded += 1
        except Exception as exc:
            requests_failed += 1
            last_error = f"finnhub:{type(exc).__name__}: {exc}"[:500]
            logger.warning(
                "Finnhub general news fetch failed; continuing with RSS",
                extra={"error": type(exc).__name__},
            )

    for feed in feeds:
        try:
            resp = await client.get(feed.url, timeout=10.0, follow_redirects=True)
            resp.raise_for_status()
            records.extend(parse_us_rss_feed(feed, resp.text))
            requests_succeeded += 1
        except Exception as exc:
            requests_failed += 1
            last_error = f"{feed.name}:{type(exc).__name__}: {exc}"[:500]
            logger.warning(
                "US RSS feed fetch failed; isolating and continuing",
                extra={"feed": feed.name, "error": type(exc).__name__},
            )

    metrics = CollectionMetrics(
        requests_total=requests_total,
        requests_succeeded=requests_succeeded,
        requests_failed=requests_failed,
        source_items_returned=len(records),
        rows_inserted=0,
        last_error=last_error,
    )
    return records, metrics


async def fetch_us_news_records(
    client: httpx.AsyncClient,
    *,
    api_key: str,
    feeds: Sequence[UsRssFeedSpec] = DEFAULT_US_RSS_FEEDS,
) -> list[RawQueueRecord]:
    records, _metrics = await fetch_us_news_with_metrics(
        client,
        api_key=api_key,
        feeds=feeds,
    )
    return records


async def us_news_job(
    session: AsyncSession,
    trade_date: date,
    *,
    client: httpx.AsyncClient | None = None,
    feeds: Sequence[UsRssFeedSpec] = DEFAULT_US_RSS_FEEDS,
) -> BatchJobResult:
    del trade_date
    settings = get_settings()
    if client is not None:
        records, metrics = await fetch_us_news_with_metrics(
            client,
            api_key=settings.finnhub_api_key,
            feeds=feeds,
        )
    else:
        async with httpx.AsyncClient(headers={"User-Agent": "stock-market-msa/0.1"}) as owned:
            records, metrics = await fetch_us_news_with_metrics(
                owned,
                api_key=settings.finnhub_api_key,
                feeds=feeds,
            )

    inserted = await enqueue_raw_events(session, records) if records else 0
    final_metrics = CollectionMetrics(
        requests_total=metrics.requests_total,
        requests_succeeded=metrics.requests_succeeded,
        requests_failed=metrics.requests_failed,
        source_items_returned=metrics.source_items_returned,
        rows_inserted=inserted,
        last_error=metrics.last_error,
    )
    await record_source_poll_status(session, "us_news", final_metrics)

    if final_metrics.status == "FAILED":
        await session.commit()
        raise SourceCollectionError(
            f"US news total failure: {final_metrics.requests_failed}/"
            f"{final_metrics.requests_total} requests failed",
            metrics=final_metrics,
        )

    logger.info("us_news batch complete", extra=final_metrics.to_dict())
    return BatchJobResult(rows_processed=inserted, metrics=final_metrics.to_dict())
