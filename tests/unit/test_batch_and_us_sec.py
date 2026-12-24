import io
import zipfile
from datetime import UTC, date, datetime
from uuid import uuid4

import pytest

from core.batch.build_briefing import render_briefing_markdown
from core.batch.cli import JOBS, build_parser
from core.batch.sec_edgar import parse_sec_submissions_json
from core.batch.sync_master import parse_dart_corp_code_zip
from core.processor.normalizers import SecEdgarNormalizer, UsNewsNormalizer, registered_sources


def test_all_four_normalizers_registered() -> None:
    assert {"dart", "kr_news", "us_news", "sec_edgar"} <= set(registered_sources())


def test_us_news_normalizer_finnhub_and_rss() -> None:
    normalizer = UsNewsNormalizer()
    event = normalizer.normalize(
        {
            "provider": "finnhub",
            "id": "fh-12345",
            "source": "Reuters",
            "headline": "NVIDIA beats earnings and lifts AI chip guidance",
            "summary": "<p>Strong HBM demand supports data center growth.</p>",
            "url": "https://example.com/nvda?utm_source=test",
            "datetime": 1766451600,
            "related": "NVDA,MU",
            "ticker": "NVDA",
        },
        ingested_at=datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
        trace_id=uuid4(),
    )
    assert event.event_kind == "US_NEWS"
    assert event.source_event_id == "fh-12345"
    assert event.ticker == "NVDA"
    assert event.canonical_url == "https://example.com/nvda"
    assert event.importance_score >= 75
    assert {"실적", "가이던스", "HBM"} <= set(event.importance_tags)


def test_sec_edgar_normalizer_8k_and_form4() -> None:
    normalizer = SecEdgarNormalizer()
    ingested_at = datetime(2026, 12, 23, 0, 0, tzinfo=UTC)
    trace_id = uuid4()

    ev_8k = normalizer.normalize(
        {
            "accession_number": "0001045810-26-000099",
            "form": "8-K",
            "cik": "0001045810",
            "ticker": "NVDA",
            "company_name": "NVIDIA CORP",
            "filing_date": "2026-12-22",
            "primary_document": "nvda-20261222.htm",
            "items": ["2.02", "9.01"],
        },
        ingested_at=ingested_at,
        trace_id=trace_id,
    )
    assert ev_8k.event_kind == "SEC_8K"
    assert ev_8k.importance_score >= 90
    assert {"8-K", "실적"} <= set(ev_8k.importance_tags)
    assert (
        ev_8k.canonical_url
        == "https://www.sec.gov/Archives/edgar/data/1045810/000104581026000099/nvda-20261222.htm"
    )

    ev_form4 = normalizer.normalize(
        {
            "accession_number": "0001045810-26-000101",
            "form": "4/A",
            "cik": "0001045810",
            "ticker": "NVDA",
            "filing_date": "2026-12-22",
        },
        ingested_at=ingested_at,
        trace_id=trace_id,
    )
    assert ev_form4.event_kind == "SEC_FORM4"
    assert ev_form4.is_correction is True
    assert "정정공시" in ev_form4.importance_tags


def test_sec_edgar_normalizer_rejects_missing_fields() -> None:
    with pytest.raises(ValueError, match="Missing required SEC EDGAR fields"):
        SecEdgarNormalizer().normalize(
            {"form": "8-K"},
            ingested_at=datetime.now(tz=UTC),
            trace_id=uuid4(),
        )


def test_parse_dart_corp_code_zip_filters_listed_only() -> None:
    xml_content = """<?xml version="1.0" encoding="UTF-8"?>
    <result>
      <list>
        <corp_code>00126380</corp_code>
        <corp_name>삼성전자</corp_name>
        <stock_code>005930</stock_code>
      </list>
      <list>
        <corp_code>99999999</corp_code>
        <corp_name>비상장회사</corp_name>
        <stock_code> </stock_code>
      </list>
    </result>""".encode()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("CORPCODE.xml", xml_content)

    parsed = parse_dart_corp_code_zip(buf.getvalue())
    assert parsed == {"005930": ("00126380", "삼성전자")}


def test_parse_sec_submissions_json_filters_form_and_date() -> None:
    data = {
        "name": "NVIDIA CORP",
        "filings": {
            "recent": {
                "form": ["8-K", "10-Q", "4", "8-K"],
                "accessionNumber": ["acc-1", "acc-2", "acc-3", "acc-old"],
                "filingDate": ["2026-12-23", "2026-12-23", "2026-12-22", "2026-11-01"],
                "primaryDocument": ["d1.htm", "d2.htm", "d3.xml", "d4.htm"],
                "items": [["2.02"], [], [], ["5.02"]],
            }
        },
    }
    records = parse_sec_submissions_json(
        data,
        ticker="NVDA",
        cik="0001045810",
        trade_date=date(2026, 12, 24),
        lookback_days=3,
    )
    assert [r.source_event_id for r in records] == ["acc-1", "acc-3"]
    assert records[0].payload_json["items"] == ["2.02"]


def test_render_briefing_markdown_and_cli_parser() -> None:
    md = render_briefing_markdown(
        trade_date=date(2026, 12, 24),
        us_macro={
            "symbols": {
                "SOXX": {
                    "label": "PHLX Semiconductor ETF Proxy",
                    "status": "ok",
                    "price": 230.5,
                    "change_pct": 2.4,
                }
            }
        },
        us_to_kr_themes=[
            {"event_kind": "SEC_8K", "title": "[NVDA] SEC 8-K", "kr_groups": ["반도체/HBM"]}
        ],
        dart_overnight=[
            {
                "title": "[삼성전자] 공급계약",
                "importance_score": 85,
                "is_correction": True,
                "correction_type": "기재정정",
            }
        ],
        news_clusters=[{"title": "반도체 수출 호조", "cluster_size": 3}],
    )
    assert "# 2026-12-24 장전 브리핑" in md
    assert "SOXX" in md and "+2.40%" in md
    assert "반도체/HBM" in md
    assert "[기재정정]" in md
    assert "(유사 3건)" in md

    parser = build_parser()
    args = parser.parse_args(["build_briefing", "--trade-date", "2026-12-24"])
    assert args.job == "build_briefing"
    assert args.trade_date == "2026-12-24"
    assert set(JOBS.keys()) == {
        "sync_master",
        "us_news",
        "sec_edgar",
        "sec_13f",
        "build_briefing",
        "dq_audit",
    }
