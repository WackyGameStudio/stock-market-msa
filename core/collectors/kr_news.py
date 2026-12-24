import argparse
import asyncio
import hashlib
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4

import feedparser
import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.source_status import CollectionMetrics, record_source_poll_status
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging, set_trace_id

logger = logging.getLogger(__name__)

_TRACKING_PARAM_PREFIXES = ("utm_", "fbclid", "gclid", "mc_", "yclid")
_TRACKING_PARAMS = frozenset({"ref", "ref_src", "from", "source"})


@dataclass(frozen=True, slots=True)
class RssFeedSpec:
    name: str
    url: str


DEFAULT_KR_RSS_FEEDS: tuple[RssFeedSpec, ...] = (
    RssFeedSpec(name="yonhap_infomax_stock", url="https://news.einfomax.co.kr/rss/S1N2.xml"),
    RssFeedSpec(name="hankyung_finance", url="https://www.hankyung.com/feed/finance"),
    RssFeedSpec(name="hankyung_economy", url="https://www.hankyung.com/feed/economy"),
    RssFeedSpec(name="mk_stock", url="https://www.mk.co.kr/rss/50200011/"),
    RssFeedSpec(name="mk_company", url="https://www.mk.co.kr/rss/50100032/"),
    RssFeedSpec(name="yonhap_all", url="https://www.yna.co.kr/rss/news.xml"),
)


def canonicalize_url(url: str) -> str:
    raw = url.strip()
    if not raw:
        return ""
    parsed = urlsplit(raw)
    clean_query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_PARAMS
        and not any(k.lower().startswith(p) for p in _TRACKING_PARAM_PREFIXES)
    ]
    clean_query.sort()
    return urlunsplit(
        (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path,
            urlencode(clean_query),
            "",
        )
    )


def make_news_event_id(
    canonical_url: str,
    feed_name: str,
    guid: str,
    title: str,
) -> str:
    key = canonical_url or f"{feed_name}|{guid}|{title.strip()}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _parse_entry_published_iso(entry: Any) -> str | None:
    raw_date = str(entry.get("published") or entry.get("updated") or "").strip()
    if raw_date:
        try:
            dt = parsedate_to_datetime(raw_date)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt.astimezone(UTC).isoformat()
        except (TypeError, ValueError):
            pass

    parsed_struct = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed_struct:
        try:
            dt = datetime(*parsed_struct[:6], tzinfo=UTC)
            return dt.isoformat()
        except (TypeError, ValueError):
            pass
    return None


def parse_rss_feed(feed: RssFeedSpec, xml_text: str) -> list[RawQueueRecord]:
    parsed = feedparser.parse(xml_text)
    records: list[RawQueueRecord] = []
    for entry in parsed.entries or []:
        title = str(entry.get("title") or "").strip()
        if not title:
            continue
        link = str(entry.get("link") or "").strip()
        canonical_url = canonicalize_url(link)
        guid = str(entry.get("id") or entry.get("guid") or "").strip()
        summary = str(entry.get("summary") or entry.get("description") or "").strip()
        published_raw = str(entry.get("published") or entry.get("updated") or "").strip()
        published_iso = _parse_entry_published_iso(entry)

        event_id = make_news_event_id(canonical_url, feed.name, guid, title)
        payload = {
            "feed_name": feed.name,
            "feed_url": feed.url,
            "title": title,
            "summary": summary,
            "link": link,
            "canonical_url": canonical_url or link,
            "published": published_raw,
            "published_iso": published_iso,
            "guid": guid,
            "license_note": "rss_metadata_only",
        }
        records.append(
            RawQueueRecord(
                source="kr_news",
                source_event_id=event_id,
                payload_json=payload,
                trace_id=uuid4(),
            )
        )
    return records


async def fetch_feed_records(client: httpx.AsyncClient, feed: RssFeedSpec) -> list[RawQueueRecord]:
    response = await client.get(feed.url, timeout=10.0, follow_redirects=True)
    response.raise_for_status()
    return parse_rss_feed(feed, response.text)


async def poll_once(
    session: AsyncSession,
    client: httpx.AsyncClient,
    *,
    feeds: Sequence[RssFeedSpec] | None = None,
) -> int:
    active_feeds = tuple(feeds) if feeds is not None else DEFAULT_KR_RSS_FEEDS
    set_trace_id(str(uuid4()))

    collected: list[RawQueueRecord] = []
    failed_feeds = 0
    last_error: str | None = None

    for feed in active_feeds:
        try:
            records = await fetch_feed_records(client, feed)
            collected.extend(records)
        except Exception as exc:
            failed_feeds += 1
            last_error = f"{feed.name}:{type(exc).__name__}: {exc}"[:500]
            logger.warning(
                "rss feed fetch failed; isolating and continuing",
                extra={"feed": feed.name, "url": feed.url, "error": type(exc).__name__},
            )

    inserted = await enqueue_raw_events(session, collected)
    metrics = CollectionMetrics(
        requests_total=len(active_feeds),
        requests_succeeded=len(active_feeds) - failed_feeds,
        requests_failed=failed_feeds,
        source_items_returned=len(collected),
        rows_inserted=inserted,
        last_error=last_error,
    )
    await record_source_poll_status(session, "kr_news", metrics)
    await session.commit()

    logger.info(
        "collector-kr-news poll complete",
        extra={
            "feeds_total": len(active_feeds),
            "feeds_failed": failed_feeds,
            "fetched": len(collected),
            "queued_new": inserted,
            "status": metrics.status,
        },
    )
    return inserted


async def run(*, once: bool = False) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)

    try:
        async with httpx.AsyncClient(
            headers={"User-Agent": "stock-market-msa/0.1 (+rss-metadata-collector)"}
        ) as client:
            while True:
                try:
                    async with factory() as session:
                        await poll_once(session, client)
                except Exception:
                    logger.exception("collector-kr-news poll cycle failed")
                    if once:
                        raise
                if once:
                    break
                await asyncio.sleep(settings.kr_news_poll_interval_seconds)
    finally:
        await engine.dispose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Korean finance RSS multi-feed collector")
    parser.add_argument("--once", action="store_true", help="Run a single poll cycle and exit")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    asyncio.run(run(once=args.once))


if __name__ == "__main__":
    main()
