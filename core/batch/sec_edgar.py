import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.config import get_settings

logger = logging.getLogger(__name__)

SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
TARGET_FORMS = frozenset({"8-K", "8-K/A", "4", "4/A"})


@dataclass(frozen=True, slots=True)
class SecWatchlistEntry:
    ticker: str
    cik: str
    name: str


CORE_US_WATCHLIST: tuple[SecWatchlistEntry, ...] = (
    SecWatchlistEntry("NVDA", "0001045810", "NVIDIA"),
    SecWatchlistEntry("AAPL", "0000320193", "Apple"),
    SecWatchlistEntry("MSFT", "0000789019", "Microsoft"),
    SecWatchlistEntry("AMZN", "0001018724", "Amazon"),
    SecWatchlistEntry("GOOGL", "0001652044", "Alphabet"),
    SecWatchlistEntry("META", "0001326801", "Meta Platforms"),
    SecWatchlistEntry("TSLA", "0001318605", "Tesla"),
    SecWatchlistEntry("AVGO", "0001730168", "Broadcom"),
    SecWatchlistEntry("MU", "0000723125", "Micron Technology"),
    SecWatchlistEntry("AMD", "0000002488", "AMD"),
    SecWatchlistEntry("QCOM", "0000804328", "Qualcomm"),
    SecWatchlistEntry("TSM", "0001046179", "TSMC"),
    SecWatchlistEntry("INTC", "0000050863", "Intel"),
    SecWatchlistEntry("ORCL", "0001341439", "Oracle"),
    SecWatchlistEntry("NFLX", "0001065280", "Netflix"),
    SecWatchlistEntry("ASML", "0000937966", "ASML"),
)


def parse_sec_submissions_json(
    data: dict[str, Any],
    *,
    ticker: str,
    cik: str,
    trade_date: date,
    lookback_days: int = 3,
    target_forms: frozenset[str] = TARGET_FORMS,
) -> list[RawQueueRecord]:
    """Extract 8-K and Form 4 filing metadata within [trade_date - lookback_days, trade_date]."""
    recent = (data.get("filings") or {}).get("recent") or {}
    forms = recent.get("form") or []
    accession_numbers = recent.get("accessionNumber") or []
    filing_dates = recent.get("filingDate") or []
    primary_docs = recent.get("primaryDocument") or []
    items_list = recent.get("items") or []
    company_name = str(data.get("name") or ticker).strip()

    window_start = trade_date - timedelta(days=lookback_days)
    records: list[RawQueueRecord] = []

    for idx, raw_form in enumerate(forms):
        form = str(raw_form or "").strip().upper()
        if form not in target_forms:
            continue
        raw_date = str(filing_dates[idx] if idx < len(filing_dates) else "").strip()
        if len(raw_date) < 10:
            continue
        try:
            filed = date.fromisoformat(raw_date[:10])
        except ValueError:
            continue
        if not (window_start <= filed <= trade_date):
            continue

        accession = str(accession_numbers[idx] if idx < len(accession_numbers) else "").strip()
        if not accession:
            continue
        primary_doc = str(primary_docs[idx] if idx < len(primary_docs) else "").strip()
        items = items_list[idx] if idx < len(items_list) else []

        records.append(
            RawQueueRecord(
                source="sec_edgar",
                source_event_id=accession,
                payload_json={
                    "accession_number": accession,
                    "form": form,
                    "cik": cik.zfill(10),
                    "ticker": ticker.upper(),
                    "company_name": company_name,
                    "filing_date": raw_date[:10],
                    "primary_document": primary_doc,
                    "items": items,
                },
                trace_id=uuid4(),
            )
        )
    return records


async def fetch_sec_watchlist_records(
    client: httpx.AsyncClient,
    *,
    user_agent: str,
    trade_date: date,
    watchlist: Sequence[SecWatchlistEntry] = CORE_US_WATCHLIST,
    lookback_days: int = 3,
    request_spacing_seconds: float = 0.12,
) -> list[RawQueueRecord]:
    if not user_agent or "example.com" in user_agent.lower():
        logger.warning(
            "SEC_EDGAR_USER_AGENT looks like a placeholder; SEC may return HTTP 403",
        )

    headers = {"User-Agent": user_agent or "stock-market-msa contact@example.com"}
    collected: list[RawQueueRecord] = []

    for idx, entry in enumerate(watchlist):
        url = SEC_SUBMISSIONS_URL.format(cik=entry.cik.zfill(10))
        try:
            resp = await client.get(url, headers=headers, timeout=15.0)
            resp.raise_for_status()
            collected.extend(
                parse_sec_submissions_json(
                    resp.json(),
                    ticker=entry.ticker,
                    cik=entry.cik,
                    trade_date=trade_date,
                    lookback_days=lookback_days,
                )
            )
        except Exception as exc:
            logger.warning(
                "SEC EDGAR submissions fetch failed; isolating and continuing",
                extra={"ticker": entry.ticker, "cik": entry.cik, "error": type(exc).__name__},
            )
        if idx < len(watchlist) - 1 and request_spacing_seconds > 0:
            # Respect SEC fair access limit (max 10 req/sec).
            await asyncio.sleep(request_spacing_seconds)

    return collected


async def sec_edgar_job(session: AsyncSession, trade_date: date) -> int:
    settings = get_settings()
    async with httpx.AsyncClient() as client:
        records = await fetch_sec_watchlist_records(
            client,
            user_agent=settings.sec_edgar_user_agent,
            trade_date=trade_date,
        )
    inserted = await enqueue_raw_events(session, records)
    logger.info("sec_edgar batch complete", extra={"fetched": len(records), "queued_new": inserted})
    return inserted
