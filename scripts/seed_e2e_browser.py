"""Deterministic database seeder & live SSE event emitter for browser UI E2E tests."""

from __future__ import annotations

import argparse
import asyncio
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from sqlalchemy import text

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from core.batch.build_briefing import build_briefing_job  # noqa: E402
from core.batch.sync_master import sync_master_job  # noqa: E402
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events  # noqa: E402
from core.processor.worker import MARKET_EVENTS_CHANNEL, process_one_batch  # noqa: E402
from core.shared.config import get_settings  # noqa: E402
from core.shared.db import create_engine, create_session_factory  # noqa: E402
from core.shared.models import DlqEvent, MarketEvent, RawIngestQueue, SourcePollStatus  # noqa: E402
from tests.unit.test_p0_p1_form4_and_experiments import AAPL_FORM4_ORIGINAL_XML  # noqa: E402
from tests.unit.test_p2_p3_13f_mcp_itch_cache import SAMPLE_13F_Q2_XML, SAMPLE_13F_Q3_XML  # noqa: E402


async def seed_all() -> None:
    engine = create_engine(get_settings().database_url)
    factory = create_session_factory(engine)
    today_kst = (datetime.now(tz=UTC) + timedelta(hours=9)).date()
    now_utc = datetime.now(tz=UTC)

    try:
        async with factory() as session, session.begin():
            await session.execute(
                text(
                    "TRUNCATE TABLE research_reports, watchlist_items, watchlists, "
                    "institutional_holdings, insider_transactions, event_entity_links, "
                    "dlq_events, market_events, raw_ingest_queue, "
                    "premarket_briefing_snapshots, premarket_briefings, batch_job_runs, "
                    "source_poll_status, entity_alias, us_kr_group_map, entity_master "
                    "RESTART IDENTITY CASCADE"
                )
            )
            await sync_master_job(
                session,
                today_kst,
                corp_code_map={"005930": ("00126380", "삼성전자")},
                fetch_remote_corp_codes=False,
            )
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261224900001",
                        payload_json={
                            "rcept_no": "20261224900001",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "단일판매ㆍ공급계약체결",
                            "rcept_dt": today_kst.strftime("%Y%m%d"),
                        },
                        trace_id=uuid4(),
                    ),
                    RawQueueRecord(
                        source="sec_edgar",
                        source_event_id="0000320193-26-900101",
                        payload_json={
                            "accession_number": "0000320193-26-900101",
                            "form": "4",
                            "cik": "0000320193",
                            "ticker": "AAPL",
                            "company_name": "Apple Inc.",
                            "filing_date": "2026-12-20",
                            "primary_document": "xslF345X05/form4.xml",
                            "xml_url": "https://www.sec.gov/Archives/edgar/data/320193/form4.xml",
                            "form4_xml": AAPL_FORM4_ORIGINAL_XML,
                        },
                        trace_id=uuid4(),
                    ),
                    RawQueueRecord(
                        source="sec_13f",
                        source_event_id="0001067983-26-900102",
                        payload_json={
                            "accession_number": "0001067983-26-900102",
                            "form": "13F-HR",
                            "amendment_type": "ORIGINAL",
                            "institution_cik": "0001067983",
                            "institution_name": "BERKSHIRE HATHAWAY",
                            "period_of_report": "2026-06-30",
                            "filing_date": "2026-08-14",
                            "xml_url": "https://www.sec.gov/Archives/edgar/data/1067983/q2.xml",
                            "info_table_xml": SAMPLE_13F_Q2_XML,
                        },
                        trace_id=uuid4(),
                    ),
                    RawQueueRecord(
                        source="sec_13f",
                        source_event_id="0001067983-26-900103",
                        payload_json={
                            "accession_number": "0001067983-26-900103",
                            "form": "13F-HR",
                            "amendment_type": "ORIGINAL",
                            "institution_cik": "0001067983",
                            "institution_name": "BERKSHIRE HATHAWAY",
                            "period_of_report": "2026-09-30",
                            "filing_date": "2026-11-14",
                            "xml_url": "https://www.sec.gov/Archives/edgar/data/1067983/q3.xml",
                            "info_table_xml": SAMPLE_13F_Q3_XML,
                        },
                        trace_id=uuid4(),
                    ),
                ],
            )
            await session.execute(
                text(
                    "UPDATE raw_ingest_queue SET ingested_at = "
                    "CAST(:ts AS timestamptz) - INTERVAL '2 hours'"
                ),
                {"ts": datetime.combine(today_kst, datetime.min.time(), tzinfo=UTC)},
            )

        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=20)
            await build_briefing_job(
                session,
                today_kst,
                macro_snapshot={
                    "as_of": today_kst.isoformat(),
                    "status": "ok",
                    "symbols": {
                        "SPY": {
                            "label": "S&P 500 ETF",
                            "status": "ok",
                            "price": 605.12,
                            "change_pct": 0.42,
                        }
                    },
                },
                fetch_live_macro=False,
            )
            session.add(
                SourcePollStatus(
                    source="dart",
                    last_attempt_at=now_utc,
                    last_success_at=now_utc,
                    last_event_ingested_at=now_utc,
                    last_status="OK",
                    requests_total=1,
                    requests_succeeded=1,
                    requests_failed=0,
                    source_items_returned=1,
                    rows_inserted=1,
                )
            )
            failed_q = RawIngestQueue(
                source="dart",
                source_event_id="e2e-dlq-seed",
                payload_json={"rcept_no": "e2e-dlq-seed", "report_nm": "복구테스트"},
                status="FAILED",
                attempts=1,
                trace_id=uuid4(),
            )
            session.add(failed_q)
            await session.flush()
            session.add(
                DlqEvent(
                    raw_queue_id=failed_q.id,
                    source="dart",
                    error_type="ValueError",
                    error_detail="E2E seeded malformed payload",
                    payload_json={"rcept_no": "e2e-dlq-seed", "report_nm": "복구테스트"},
                )
            )
        print(f"Seeded browser E2E database for {today_kst.isoformat()}")
    finally:
        await engine.dispose()


async def emit_live_event() -> None:
    engine = create_engine(get_settings().database_url)
    factory = create_session_factory(engine)
    now_utc = datetime.now(tz=UTC)
    source_id = f"e2e-live-{uuid4().hex[:8]}"
    try:
        async with factory() as session, session.begin():
            ev = MarketEvent(
                event_kind="DART_FILING",
                source="dart",
                source_event_id=source_id,
                title="[삼성전자] E2E 실시간 SSE 테스트 공시",
                summary_snippet="Playwright SSE DOM 갱신 확인용",
                published_at=now_utc,
                ingested_at=now_utc,
                importance_score=88,
                importance_tags=["공급계약"],
                is_cluster_primary=True,
                publish_seq=int(
                    await session.scalar(text("SELECT nextval('market_events_publish_seq')"))
                ),
            )
            session.add(ev)
            await session.flush()
            payload = str(ev.id)
            await session.execute(
                text("SELECT pg_notify(:ch, :payload)"),
                {"ch": MARKET_EVENTS_CHANNEL, "payload": payload},
            )
        print(f"Emitted live SSE event id={ev.id} ({source_id})")
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed browser E2E DB or emit a live SSE event")
    parser.add_argument("--emit-live-event", action="store_true")
    args = parser.parse_args()
    if args.emit_live_event:
        asyncio.run(emit_live_event())
    else:
        asyncio.run(seed_all())


if __name__ == "__main__":
    main()
