import importlib.util
import json
import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from core.api.cache import InMemoryTTLCache
from core.api.entitlements import (
    apply_event_entitlement,
    resolve_entitlement_policy,
)
from core.api.schemas import EventItem
from core.collectors.queue_writer import RawQueueRecord
from core.processor.normalizers.sec_13f_xml import (
    compute_qoq_holding_changes,
    parse_13f_information_table_xml,
    reconstruct_effective_13f_holdings,
)
from core.shared.broker_kafka import KafkaIngestBroker
from poc.itch_orderbook import (
    AddOrder,
    ItchFeedEngine,
    OrderCancel,
    OrderDelete,
    OrderExecuted,
    decode_moldudp64_packet,
    encode_add_order,
    encode_moldudp64_packet,
    encode_order_cancel,
    encode_order_delete,
    encode_order_executed,
)

ROOT = Path(__file__).resolve().parents[2]

SAMPLE_13F_Q2_XML = """<?xml version="1.0" encoding="UTF-8"?>
<informationTable xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">
  <infoTable>
    <nameOfIssuer>APPLE INC</nameOfIssuer>
    <titleOfClass>COM</titleOfClass>
    <cusip>037833100</cusip>
    <value>20000000</value>
    <shrsOrPrnAmt>
      <sshPrnamt>100000</sshPrnamt>
      <sshPrnamtType>SH</sshPrnamtType>
    </shrsOrPrnAmt>
  </infoTable>
  <infoTable>
    <nameOfIssuer>NVIDIA CORP</nameOfIssuer>
    <titleOfClass>COM</titleOfClass>
    <cusip>67066G104</cusip>
    <value>5000000</value>
    <shrsOrPrnAmt>
      <sshPrnamt>40000</sshPrnamt>
      <sshPrnamtType>SH</sshPrnamtType>
    </shrsOrPrnAmt>
    <putCall>Put</putCall>
  </infoTable>
</informationTable>"""

SAMPLE_13F_Q3_XML = """<?xml version="1.0" encoding="UTF-8"?>
<informationTable xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">
  <infoTable>
    <nameOfIssuer>APPLE INC</nameOfIssuer>
    <titleOfClass>COM</titleOfClass>
    <cusip>037833100</cusip>
    <value>25000000</value>
    <shrsOrPrnAmt>
      <sshPrnamt>120000</sshPrnamt>
      <sshPrnamtType>SH</sshPrnamtType>
    </shrsOrPrnAmt>
  </infoTable>
</informationTable>"""

SAMPLE_13F_Q3_NEW_HOLDINGS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<informationTable xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">
  <infoTable>
    <nameOfIssuer>MICROSOFT CORP</nameOfIssuer>
    <titleOfClass>COM</titleOfClass>
    <cusip>594918104</cusip>
    <value>10000000</value>
    <shrsOrPrnAmt>
      <sshPrnamt>25000</sshPrnamt>
      <sshPrnamtType>SH</sshPrnamtType>
    </shrsOrPrnAmt>
  </infoTable>
</informationTable>"""


def test_13f_restatement_vs_new_holdings_and_qoq_guard() -> None:
    t_q2 = datetime(2026, 8, 14, 21, 0, tzinfo=UTC)
    t_q3 = datetime(2026, 11, 14, 21, 0, tzinfo=UTC)
    t_q3_add = datetime(2026, 11, 20, 21, 0, tzinfo=UTC)

    q2_rows = parse_13f_information_table_xml(
        SAMPLE_13F_Q2_XML,
        accession_number="acc-q2",
        form_type="13F-HR",
        institution_cik="0001067983",
        institution_name="Berkshire Hathaway Inc",
        period_of_report=date(2026, 6, 30),
        filing_date=date(2026, 8, 14),
        available_at=t_q2,
        xml_url="https://www.sec.gov/q2.xml",
    )
    assert len(q2_rows) == 2
    assert q2_rows[0].issuer_ticker == "AAPL"
    assert q2_rows[1].put_call == "PUT"

    q3_rows = parse_13f_information_table_xml(
        SAMPLE_13F_Q3_XML,
        accession_number="acc-q3",
        form_type="13F-HR",
        institution_cik="0001067983",
        institution_name="Berkshire Hathaway Inc",
        period_of_report=date(2026, 9, 30),
        filing_date=date(2026, 11, 14),
        available_at=t_q3,
        xml_url="https://www.sec.gov/q3.xml",
    )
    q3_new = parse_13f_information_table_xml(
        SAMPLE_13F_Q3_NEW_HOLDINGS_XML,
        accession_number="acc-q3-add",
        form_type="13F-HR/A",
        amendment_type="NEW_HOLDINGS",
        institution_cik="0001067983",
        institution_name="Berkshire Hathaway Inc",
        period_of_report=date(2026, 9, 30),
        filing_date=date(2026, 11, 20),
        available_at=t_q3_add,
        xml_url="https://www.sec.gov/q3_add.xml",
    )
    q3_restate = parse_13f_information_table_xml(
        SAMPLE_13F_Q3_XML,
        accession_number="acc-q3-rest",
        form_type="13F-HR/A",
        amendment_type="RESTATEMENT",
        institution_cik="0001067983",
        institution_name="Berkshire Hathaway Inc",
        period_of_report=date(2026, 9, 30),
        filing_date=date(2026, 11, 25),
        available_at=datetime(2026, 11, 25, 21, 0, tzinfo=UTC),
        xml_url="https://www.sec.gov/q3_rest.xml",
    )

    # NEW_HOLDINGS keeps AAPL AND adds MSFT
    eff_add = reconstruct_effective_13f_holdings(q2_rows + q3_rows + q3_new, as_of=t_q3_add)
    q3_tickers_add = {r.issuer_ticker for r in eff_add if r.period_of_report == date(2026, 9, 30)}
    assert q3_tickers_add == {"AAPL", "MSFT"}

    # RESTATEMENT replaces the entire quarter (MSFT removed)
    eff_rest = reconstruct_effective_13f_holdings(q2_rows + q3_rows + q3_new + q3_restate)
    q3_tickers_rest = {r.issuer_ticker for r in eff_rest if r.period_of_report == date(2026, 9, 30)}
    assert q3_tickers_rest == {"AAPL"}

    # QoQ change: 100k -> 120k = +20k (+20.00%)
    qoq = compute_qoq_holding_changes([r for r in eff_add if r.issuer_ticker == "AAPL"])
    latest = qoq[0]
    assert latest.comparable is True
    assert latest.qoq_shares_change == Decimal("20000.0000")
    assert latest.qoq_pct_change == Decimal("20.00")
    assert qoq[1].hold_reason == "PRIOR_QUARTER_MISSING"

    # Unadjusted split holds comparison
    qoq_unadj = compute_qoq_holding_changes(
        [r for r in eff_add if r.issuer_ticker == "AAPL"],
        split_adjusted=False,
    )
    assert qoq_unadj[0].comparable is False
    assert qoq_unadj[0].hold_reason == "SPLIT_ADJUSTMENT_MISSING"


def test_entitlement_policy_redacts_news_only_in_restricted_tier() -> None:
    now = datetime(2026, 12, 24, 0, 0, tzinfo=UTC)
    news_ev = EventItem(
        id=1,
        event_kind="KR_NEWS",
        source="kr_news",
        source_event_id="n1",
        title="뉴스 제목",
        summary_snippet="저작권 제한 스니펫",
        published_at=now,
        ingested_at=now,
        processed_at=now,
        importance_score=60,
        provenance_json={"license": "rss_metadata_only"},
    )
    filing_ev = EventItem(
        id=2,
        event_kind="SEC_FORM4",
        source="sec_edgar",
        source_event_id="f1",
        title="[AAPL] Form 4",
        summary_snippet="Public filing summary",
        published_at=now,
        ingested_at=now,
        processed_at=now,
        importance_score=70,
        provenance_json={"license": "public_filing"},
    )

    restricted = resolve_entitlement_policy(x_entitlement_tier="restricted")
    r_news = apply_event_entitlement(news_ev, restricted)
    r_filing = apply_event_entitlement(filing_ev, restricted)

    assert r_news.summary_snippet is None
    assert r_news.provenance_json["withheld_fields"] == ["summary_snippet"]
    assert r_news.provenance_json["ai_training_allowed"] is False
    assert r_filing.summary_snippet == "Public filing summary"
    assert r_filing.provenance_json["ai_training_allowed"] is True


async def test_mcp_server_jsonrpc_and_envelope() -> None:
    spec = importlib.util.spec_from_file_location(
        "mcp_server", ROOT / "consumers" / "mcp-server" / "server.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["mcp_server"] = mod
    spec.loader.exec_module(mod)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/stocks/AAPL/insiders":
            return httpx.Response(
                200,
                json={
                    "ticker": "AAPL",
                    "as_of": "2026-12-22T01:00:00Z",
                    "total_amount_status": "UNDETERMINED",
                    "total_amount_usd": None,
                    "confirmed_subtotal_usd": "150.000000",
                    "unknown_price_count": 1,
                    "items": [
                        {
                            "accession_number": "0000320193-26-000002",
                            "form_type": "4/A",
                            "is_amendment": True,
                            "amendment_action": "MODIFY",
                            "xml_url": "https://www.sec.gov/amend.xml",
                            "xml_xpath": (
                                "/ownershipDocument/nonDerivativeTable/nonDerivativeTransaction[1]"
                            ),
                            "filing_date": "2026-12-22",
                            "available_at": "2026-12-22T01:00:00Z",
                        }
                    ],
                },
            )
        return httpx.Response(404, json={"detail": "not found"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        dispatcher = mod.McpToolDispatcher("http://core-api:8000", client=client)
        init_resp = await dispatcher.handle_jsonrpc(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize"}
        )
        assert init_resp["result"]["serverInfo"]["name"] == "stock-market-msa-mcp"

        tools_resp = await dispatcher.handle_jsonrpc(
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}
        )
        tool_names = {t["name"] for t in tools_resp["result"]["tools"]}
        assert len(tool_names) == 8
        assert {"get_insider_trades", "get_stock_dossier", "list_watchlists"} <= tool_names

        call_resp = await dispatcher.handle_jsonrpc(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "get_insider_trades", "arguments": {"ticker": "AAPL"}},
            }
        )
        assert call_resp["result"]["isError"] is False
        envelope = json.loads(call_resp["result"]["content"][0]["text"])
        assert envelope["as_of"] == "2026-12-22T01:00:00Z"
        assert len(envelope["citations"]) == 1
        assert envelope["correction_warnings"]
        assert envelope["hold_reasons"]


async def test_ttl_cache_and_kafka_broker_adapter() -> None:
    cache = InMemoryTTLCache(max_entries=2)
    await cache.set("k1", "v1", ttl_seconds=60)
    await cache.set("k2", "v2", ttl_seconds=60)
    assert await cache.get("k1") == "v1"
    await cache.set("k3", "v3", ttl_seconds=60)
    assert await cache.get("k1") is None  # evicted
    assert await cache.get("k3") == "v3"
    await cache.close()

    class _FakeTransport:
        def __init__(self) -> None:
            self.items: list[tuple[int, str, bytes]] = []
            self.committed: dict[str, int] = {}

        async def send(self, topic: str, key: str, value: bytes) -> None:
            del topic
            self.items.append((len(self.items), key, value))

        async def poll(self, topic: str, *, max_records: int) -> list[tuple[int, bytes]]:
            start = self.committed.get(topic, 0)
            return [(o, v) for o, _k, v in self.items[start : start + max_records]]

        async def commit(self, topic: str, offset: int) -> None:
            self.committed[topic] = offset

    transport = _FakeTransport()
    broker = KafkaIngestBroker(transport=transport)
    sent = await broker.publish(
        None,  # type: ignore[arg-type]
        [RawQueueRecord(source="dart", source_event_id="r1", payload_json={"x": 1})],
    )
    assert sent == 1
    claimed = await broker.claim(None, sources=("dart",), batch_size=10)  # type: ignore[arg-type]
    assert len(claimed) == 1 and claimed[0].source_event_id == "r1"
    await broker.ack(None, claimed[0].offset, processed_at=datetime.now(tz=UTC))  # type: ignore[arg-type]
    assert await broker.claim(None, sources=("dart",), batch_size=10) == []  # type: ignore[arg-type]


def test_itch50_moldudp64_orderbook_and_gap_resync() -> None:
    engine = ItchFeedEngine(expected_session="NASD000001", next_seq=1)

    m1 = encode_add_order(AddOrder(1, 0, 1000, 101, "B", 100, "AAPL", Decimal("225.5000")))
    m2 = encode_add_order(AddOrder(1, 0, 1001, 102, "S", 200, "AAPL", Decimal("225.7500")))
    m3 = encode_order_executed(OrderExecuted(1, 0, 1002, 102, 50, 9001))
    m4 = encode_order_cancel(OrderCancel(1, 0, 1003, 101, 20))
    pkt1 = decode_moldudp64_packet(encode_moldudp64_packet("NASD000001", 1, [m1, m2, m3, m4]))
    assert engine.ingest_packet(pkt1) == "OK"

    book = engine.books["AAPL"]
    assert book.stale is False
    assert book.best_bid == (Decimal("225.5000"), 80)
    assert book.best_ask == (Decimal("225.7500"), 150)
    assert book.spread == Decimal("0.2500")

    # Delete bid order
    m5 = encode_order_delete(OrderDelete(1, 0, 1004, 101))
    pkt2 = decode_moldudp64_packet(encode_moldudp64_packet("NASD000001", 5, [m5]))
    assert engine.ingest_packet(pkt2) == "OK"
    assert book.best_bid is None

    # Duplicate packet ignored
    assert engine.ingest_packet(pkt2) == "DUPLICATE"

    # Sequence gap (expected 6, received 8) -> marks book stale!
    m8 = encode_add_order(AddOrder(1, 0, 1008, 103, "B", 50, "AAPL", Decimal("225.6000")))
    pkt_gap = decode_moldudp64_packet(encode_moldudp64_packet("NASD000001", 8, [m8]))
    assert engine.ingest_packet(pkt_gap) == "GAP"
    assert book.stale is True
    assert engine.tracker.gaps_detected == [(6, 7)]

    # Snapshot resync clears stale flag and restores tracker
    engine.resync_snapshot(
        "AAPL",
        [AddOrder(1, 0, 2000, 201, "B", 300, "AAPL", Decimal("225.7000"))],
        next_seq=9,
    )
    assert book.stale is False
    assert engine.tracker.resync_required is False
    assert book.best_bid == (Decimal("225.7000"), 300)
    with pytest.raises(ValueError, match="too short"):
        decode_moldudp64_packet(b"short")
