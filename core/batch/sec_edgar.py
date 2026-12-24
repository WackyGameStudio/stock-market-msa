import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.source_status import (
    BatchJobResult,
    CollectionMetrics,
    SourceCollectionError,
    record_source_poll_status,
)
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.processor.normalizers.sec_form4_xml import build_sec_raw_xml_url
from core.shared.config import get_settings

logger = logging.getLogger(__name__)

SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
TARGET_FORMS = frozenset({"8-K", "8-K/A", "4", "4/A"})


@dataclass(frozen=True, slots=True)
class SecWatchlistEntry:
    ticker: str
    cik: str
    name: str
    cusip: str | None = None


CORE_US_WATCHLIST: tuple[SecWatchlistEntry, ...] = (
    SecWatchlistEntry("NVDA", "0001045810", "NVIDIA", "67066G104"),
    SecWatchlistEntry("AAPL", "0000320193", "Apple", "037833100"),
    SecWatchlistEntry("MSFT", "0000789019", "Microsoft", "594918104"),
    SecWatchlistEntry("AMZN", "0001018724", "Amazon", "023135106"),
    SecWatchlistEntry("GOOGL", "0001652044", "Alphabet", "02079K305"),
    SecWatchlistEntry("META", "0001326801", "Meta Platforms", "30303M102"),
    SecWatchlistEntry("TSLA", "0001318605", "Tesla", "88160R101"),
    SecWatchlistEntry("AVGO", "0001730168", "Broadcom", "11135F101"),
    SecWatchlistEntry("MU", "0000723125", "Micron Technology", "595112103"),
    SecWatchlistEntry("AMD", "0000002488", "AMD", "007903107"),
    SecWatchlistEntry("QCOM", "0000804328", "Qualcomm", "747525103"),
    SecWatchlistEntry("TSM", "0001046179", "TSMC", "874039100"),
    SecWatchlistEntry("INTC", "0000050863", "Intel", "458140100"),
    SecWatchlistEntry("ORCL", "0001341439", "Oracle", "68389X105"),
    SecWatchlistEntry("NFLX", "0001065280", "Netflix", "64110L106"),
    SecWatchlistEntry("ASML", "0000937966", "ASML", "N07059210"),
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

        payload: dict[str, Any] = {
            "accession_number": accession,
            "form": form,
            "cik": cik.zfill(10),
            "ticker": ticker.upper(),
            "company_name": company_name,
            "filing_date": raw_date[:10],
            "primary_document": primary_doc,
            "items": items,
        }
        if form in ("4", "4/A") and primary_doc:
            payload["xml_url"] = build_sec_raw_xml_url(cik, accession, primary_doc)

        records.append(
            RawQueueRecord(
                source="sec_edgar",
                source_event_id=accession,
                payload_json=payload,
                trace_id=uuid4(),
            )
        )
    return records


async def fetch_sec_watchlist_with_metrics(
    client: httpx.AsyncClient,
    *,
    user_agent: str,
    trade_date: date,
    watchlist: Sequence[SecWatchlistEntry] = CORE_US_WATCHLIST,
    lookback_days: int = 3,
    request_spacing_seconds: float = 0.12,
    fetch_form4_xml: bool = False,
) -> tuple[list[RawQueueRecord], CollectionMetrics]:
    if not user_agent or "example.com" in user_agent.lower():
        logger.warning(
            "SEC_EDGAR_USER_AGENT looks like a placeholder; SEC may return HTTP 403",
        )

    headers = {"User-Agent": user_agent or "stock-market-msa contact@example.com"}
    collected: list[RawQueueRecord] = []
    requests_total = len(watchlist)
    requests_succeeded = 0
    requests_failed = 0
    last_error: str | None = None

    for idx, entry in enumerate(watchlist):
        url = SEC_SUBMISSIONS_URL.format(cik=entry.cik.zfill(10))
        try:
            resp = await client.get(url, headers=headers, timeout=15.0)
            resp.raise_for_status()
            parsed_records = parse_sec_submissions_json(
                resp.json(),
                ticker=entry.ticker,
                cik=entry.cik,
                trade_date=trade_date,
                lookback_days=lookback_days,
            )
            if fetch_form4_xml:
                for rec in parsed_records:
                    xml_url = rec.payload_json.get("xml_url")
                    if xml_url and rec.payload_json.get("form") in ("4", "4/A"):
                        try:
                            if request_spacing_seconds > 0:
                                await asyncio.sleep(request_spacing_seconds)
                            xml_resp = await client.get(str(xml_url), headers=headers, timeout=15.0)
                            xml_resp.raise_for_status()
                            rec.payload_json["form4_xml"] = xml_resp.text
                        except Exception as xml_exc:
                            logger.warning(
                                "SEC Form 4 XML fetch failed; preserving metadata",
                                extra={
                                    "ticker": entry.ticker,
                                    "accession": rec.source_event_id,
                                    "error": type(xml_exc).__name__,
                                },
                            )
            collected.extend(parsed_records)
            requests_succeeded += 1
        except Exception as exc:
            requests_failed += 1
            last_error = f"{entry.ticker}:{type(exc).__name__}: {exc}"[:500]
            logger.warning(
                "SEC EDGAR submissions fetch failed; isolating and continuing",
                extra={"ticker": entry.ticker, "cik": entry.cik, "error": type(exc).__name__},
            )
        if idx < len(watchlist) - 1 and request_spacing_seconds > 0:
            # Respect SEC fair access limit (max 10 req/sec).
            await asyncio.sleep(request_spacing_seconds)

    metrics = CollectionMetrics(
        requests_total=requests_total,
        requests_succeeded=requests_succeeded,
        requests_failed=requests_failed,
        source_items_returned=len(collected),
        rows_inserted=0,
        last_error=last_error,
    )
    return collected, metrics


async def fetch_sec_watchlist_records(
    client: httpx.AsyncClient,
    *,
    user_agent: str,
    trade_date: date,
    watchlist: Sequence[SecWatchlistEntry] = CORE_US_WATCHLIST,
    lookback_days: int = 3,
    request_spacing_seconds: float = 0.12,
) -> list[RawQueueRecord]:
    records, _metrics = await fetch_sec_watchlist_with_metrics(
        client,
        user_agent=user_agent,
        trade_date=trade_date,
        watchlist=watchlist,
        lookback_days=lookback_days,
        request_spacing_seconds=request_spacing_seconds,
    )
    return records


async def sec_edgar_job(
    session: AsyncSession,
    trade_date: date,
    *,
    client: httpx.AsyncClient | None = None,
    watchlist: Sequence[SecWatchlistEntry] = CORE_US_WATCHLIST,
    request_spacing_seconds: float = 0.12,
    fetch_form4_xml: bool | None = None,
) -> BatchJobResult:
    settings = get_settings()
    do_fetch_xml = settings.sec_fetch_form4_xml if fetch_form4_xml is None else fetch_form4_xml
    if client is not None:
        records, metrics = await fetch_sec_watchlist_with_metrics(
            client,
            user_agent=settings.sec_edgar_user_agent,
            trade_date=trade_date,
            watchlist=watchlist,
            request_spacing_seconds=request_spacing_seconds,
            fetch_form4_xml=do_fetch_xml,
        )
    else:
        async with httpx.AsyncClient() as owned_client:
            records, metrics = await fetch_sec_watchlist_with_metrics(
                owned_client,
                user_agent=settings.sec_edgar_user_agent,
                trade_date=trade_date,
                watchlist=watchlist,
                request_spacing_seconds=request_spacing_seconds,
                fetch_form4_xml=do_fetch_xml,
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
    await record_source_poll_status(session, "sec_edgar", final_metrics)

    if final_metrics.status == "FAILED":
        await session.commit()
        raise SourceCollectionError(
            f"SEC EDGAR total failure: {final_metrics.requests_failed}/"
            f"{final_metrics.requests_total} requests failed",
            metrics=final_metrics,
        )

    logger.info("sec_edgar batch complete", extra=final_metrics.to_dict())
    return BatchJobResult(rows_processed=inserted, metrics=final_metrics.to_dict())
