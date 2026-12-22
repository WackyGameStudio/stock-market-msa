from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from core.collectors.kr_news import (
    RssFeedSpec,
    canonicalize_url,
    parse_rss_feed,
    poll_once,
)
from core.processor.deduplicator import compute_title_similarity
from core.processor.entity_resolver import (
    AliasCandidate,
    EntityCandidate,
    match_entities_in_memory,
)
from core.processor.normalizers import DartNormalizer, KrNewsNormalizer, registered_sources


def test_default_normalizers_registered() -> None:
    assert {"dart", "kr_news"} <= set(registered_sources())


def test_dart_normalizer_regular_and_correction() -> None:
    normalizer = DartNormalizer()
    ingested_at = datetime(2026, 12, 23, 1, 0, tzinfo=UTC)
    trace_id = uuid4()

    regular = normalizer.normalize(
        {
            "rcept_no": "20261223000123",
            "corp_code": "00126380",
            "corp_name": "삼성전자",
            "stock_code": "005930",
            "report_nm": "단일판매ㆍ공급계약체결",
            "rcept_dt": "20261223",
            "flr_nm": "삼성전자",
        },
        ingested_at=ingested_at,
        trace_id=trace_id,
        raw_queue_id=1,
    )
    assert regular.event_kind == "DART_FILING"
    assert regular.is_correction is False
    assert regular.importance_score >= 85
    assert "공급계약" in regular.importance_tags
    assert regular.canonical_url == "https://dart.fss.or.kr/dsaf001/main.do?rcpNo=20261223000123"
    assert regular.provenance_json["corp_code"] == "00126380"

    corrected = normalizer.normalize(
        {
            "rcept_no": "20261223000456",
            "corp_code": "00126380",
            "corp_name": "삼성전자",
            "stock_code": "005930",
            "report_nm": "[기재정정] 단일판매ㆍ공급계약체결",
            "rcept_dt": "20261223",
        },
        ingested_at=ingested_at,
        trace_id=trace_id,
    )
    assert corrected.is_correction is True
    assert corrected.correction_type == "기재정정"
    assert corrected.base_title == "단일판매ㆍ공급계약체결"
    assert "정정공시" in corrected.importance_tags
    assert corrected.importance_score == min(100, regular.importance_score + 5)


def test_dart_normalizer_rejects_missing_required_fields() -> None:
    normalizer = DartNormalizer()
    with pytest.raises(ValueError, match="Missing required OpenDART fields"):
        normalizer.normalize(
            {"rcept_no": "20261223000999"},
            ingested_at=datetime.now(tz=UTC),
            trace_id=uuid4(),
        )


def test_kr_news_normalizer_html_snippet_and_url() -> None:
    url = "https://www.hankyung.com/article/12345?utm_source=rss&page=1#top"
    assert canonicalize_url(url) == "https://www.hankyung.com/article/12345?page=1"

    normalizer = KrNewsNormalizer()
    long_summary = "<p>" + ("삼성전자 HBM 공급계약 수주 확대 " * 30) + "</p>"
    event = normalizer.normalize(
        {
            "feed_name": "hankyung_finance",
            "title": "<b>[단독]</b> 삼성전자, HBM 대규모 공급계약 체결",
            "summary": long_summary,
            "link": url,
            "published": "Wed, 23 Dec 2026 01:15:00 +0900",
        },
        ingested_at=datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
        trace_id=uuid4(),
    )
    assert event.event_kind == "KR_NEWS"
    assert "<b>" not in event.title
    assert event.summary_snippet is not None
    assert "<p>" not in event.summary_snippet
    assert len(event.summary_snippet) <= 300
    assert event.canonical_url == "https://www.hankyung.com/article/12345?page=1"
    assert event.importance_score >= 80
    assert {"단독", "공급계약"} <= set(event.importance_tags)


def test_kr_news_normalizer_rejects_empty_title() -> None:
    normalizer = KrNewsNormalizer()
    with pytest.raises(ValueError, match="Missing required kr_news field"):
        normalizer.normalize(
            {"title": "   ", "link": "https://example.com"},
            ingested_at=datetime.now(tz=UTC),
            trace_id=uuid4(),
        )


def test_deduplicator_similarity_thresholds() -> None:
    sim_high = compute_title_similarity(
        "[속보] 삼성전자 4분기 영업이익 시장 예상치 상회",
        "삼성전자 4분기 영업이익 시장 예상치 상회(종합)",
    )
    sim_low = compute_title_similarity(
        "삼성전자 4분기 영업이익 시장 예상치 상회",
        "원달러 환율 급락하며 코스닥 바이오 테마 약세",
    )
    assert sim_high >= 0.65
    assert sim_low < 0.30


def test_entity_resolver_matching_and_short_alias_guard() -> None:
    entities = [
        EntityCandidate(
            id=1,
            entity_type="STOCK",
            market="KR",
            primary_code="005930",
            corp_code="00126380",
            name_ko="삼성전자",
            name_en="Samsung Electronics",
            bt2_group_id="kr_semiconductor_hbm",
        ),
        EntityCandidate(
            id=2,
            entity_type="STOCK",
            market="KR",
            primary_code="000660",
            corp_code="00164779",
            name_ko="SK하이닉스",
            name_en="SK Hynix",
            bt2_group_id="kr_semiconductor_hbm",
        ),
        EntityCandidate(
            id=10,
            entity_type="GROUP",
            market="KR",
            primary_code="kr_semiconductor_hbm",
            name_ko="반도체/HBM",
        ),
    ]
    aliases = [
        AliasCandidate(entity_id=1, alias_text="삼전"),
        AliasCandidate(entity_id=2, alias_text="S"),  # 1-char noisy alias must be ignored
        AliasCandidate(entity_id=2, alias_text="SK"),  # ASCII word-boundary guard
    ]

    news = KrNewsNormalizer().normalize(
        {
            "feed_name": "mk_stock",
            "title": "삼전, DESK 이슈와 무관하게 HBM 투자 확대",
            "link": "https://www.mk.co.kr/news/1",
        },
        ingested_at=datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
        trace_id=uuid4(),
    )
    links = match_entities_in_memory(news, entities, aliases)
    link_map = {link.entity_id: link for link in links}
    assert link_map[1].match_method == "ALIAS"
    assert link_map[10].match_method == "GROUP_MAP"
    assert 2 not in link_map  # neither "S" nor "SK" inside "DESK" should match


async def test_kr_news_poll_isolates_failing_feed(monkeypatch: pytest.MonkeyPatch) -> None:
    good_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><title>Test</title>
      <item>
        <title>삼성전자 HBM 공급계약 속보</title>
        <link>https://example.com/news/1?utm_source=test</link>
        <description>요약 텍스트</description>
        <pubDate>Wed, 23 Dec 2026 01:00:00 +0900</pubDate>
      </item>
    </channel></rss>"""

    feeds = (
        RssFeedSpec(name="broken_feed", url="https://broken.example/rss"),
        RssFeedSpec(name="healthy_feed", url="https://healthy.example/rss"),
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if "broken.example" in str(request.url):
            raise httpx.ConnectTimeout("timeout")
        return httpx.Response(200, text=good_xml)

    captured_records = []

    async def fake_enqueue(_session, records):
        captured_records.extend(records)
        return len(records)

    monkeypatch.setattr("core.collectors.kr_news.enqueue_raw_events", fake_enqueue)
    session = AsyncMock()

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        inserted = await poll_once(session, client, feeds=feeds)

    assert inserted == 1
    assert len(captured_records) == 1
    assert captured_records[0].source == "kr_news"
    assert captured_records[0].payload_json["canonical_url"] == "https://example.com/news/1"

    parsed = parse_rss_feed(feeds[1], good_xml)
    assert len(parsed) == 1
