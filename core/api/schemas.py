from datetime import date, datetime
from typing import Any

from pydantic import BaseModel, Field


class ErrorResponse(BaseModel):
    detail: str
    trace_id: str


class EntityTag(BaseModel):
    entity_id: int
    entity_type: str
    market: str
    primary_code: str
    name_ko: str | None = None
    name_en: str | None = None
    bt2_group_id: str | None = None
    bt2_group_name: str | None = None
    match_method: str
    confidence: float


class EventItem(BaseModel):
    id: int
    event_kind: str
    source: str
    source_event_id: str
    title: str
    summary_snippet: str | None = None
    canonical_url: str | None = None
    published_at: datetime
    ingested_at: datetime
    processed_at: datetime
    importance_score: int
    importance_tags: list[str] = Field(default_factory=list)
    dedup_cluster_id: str | None = None
    is_cluster_primary: bool = True
    parent_event_id: int | None = None
    root_event_id: int | None = None
    linkage_status: str | None = None
    publish_seq: int | None = None
    is_correction: bool = False
    correction_type: str | None = None
    provenance_json: dict[str, Any] = Field(default_factory=dict)
    entities: list[EntityTag] = Field(default_factory=list)


class LiveEventsResponse(BaseModel):
    items: list[EventItem]
    next_cursor: str | None = None
    has_more: bool = False


class PremarketBriefingResponse(BaseModel):
    trade_date: date
    us_macro_json: dict[str, Any]
    us_to_kr_themes_json: list[dict[str, Any]]
    dart_overnight_json: list[dict[str, Any]]
    news_clusters_json: list[dict[str, Any]]
    markdown_summary: str
    version: int
    as_of_at: datetime | None = None
    input_status_json: dict[str, Any] = Field(default_factory=dict)
    generated_at: datetime


class StockTimelineResponse(BaseModel):
    stock_code: str
    market: str = "KR"
    primary_code: str = ""
    name_ko: str | None = None
    name_en: str | None = None
    bt2_group_id: str | None = None
    bt2_group_name: str | None = None
    items: list[EventItem]


class EntityResolveItem(BaseModel):
    id: int
    entity_type: str
    market: str
    primary_code: str
    corp_code: str | None = None
    cik: str | None = None
    cusip: str | None = None
    name_ko: str | None = None
    name_en: str | None = None
    bt2_group_id: str | None = None
    bt2_group_name: str | None = None
    matched_alias: str | None = None


class EntityResolveResponse(BaseModel):
    query: str
    items: list[EntityResolveItem]


class BatchRunSummary(BaseModel):
    id: int
    job_name: str
    trade_date: date
    status: str
    started_at: datetime
    finished_at: datetime | None = None
    rows_processed: int
    error_message: str | None = None
    metrics_json: dict[str, Any] = Field(default_factory=dict)


class SourceHealthSummary(BaseModel):
    source: str
    last_status: str
    last_attempt_at: datetime | None = None
    last_success_at: datetime | None = None
    last_event_ingested_at: datetime | None = None
    requests_total: int = 0
    requests_succeeded: int = 0
    requests_failed: int = 0
    source_items_returned: int = 0
    rows_inserted: int = 0
    last_error: str | None = None


class PipelineHealthResponse(BaseModel):
    status: str
    liveness: str = "ok"
    data_quality_status: str = "ok"
    db: str
    trace_id: str
    source_freshness: dict[str, datetime] = Field(default_factory=dict)
    sources: dict[str, SourceHealthSummary] = Field(default_factory=dict)
    queue_pending: int = 0
    queue_failed: int = 0
    dlq_unprocessed: int = 0
    recent_batch_runs: list[BatchRunSummary] = Field(default_factory=list)


class InsiderTransactionItem(BaseModel):
    accession_number: str
    form_type: str
    amended_accession_number: str | None = None
    is_amendment: bool
    amendment_action: str
    target_row_key: str | None = None
    xml_url: str
    table_kind: str
    row_index: int
    xml_xpath: str
    issuer_cik: str
    issuer_ticker: str | None = None
    reporting_owners: list[dict[str, Any]] = Field(default_factory=list)
    security_title: str
    transaction_date: date | None = None
    filing_date: date
    available_at: datetime
    transaction_code: str | None = None
    acquired_disposed_code: str | None = None
    shares: str | None = None
    shares_unit: str = "shares"
    price_per_share: str | None = None
    price_unit: str = "USD/share"
    currency: str = "USD"
    computed_amount: str | None = None
    amount_is_computed: bool = True
    price_missing_reason: str | None = None
    footnotes: list[dict[str, Any]] = Field(default_factory=list)
    is_10b5_1_plan: bool | None = None
    shares_owned_following: str | None = None


class InsiderTransactionsResponse(BaseModel):
    ticker: str
    issuer_cik: str | None = None
    as_of: datetime | None = None
    currency: str = "USD"
    shares_unit: str = "shares"
    total_amount_status: str
    total_amount_usd: str | None = None
    confirmed_subtotal_usd: str
    unknown_price_count: int = 0
    excluded_non_common_count: int = 0
    items: list[InsiderTransactionItem] = Field(default_factory=list)


class InstitutionalHoldingItem(BaseModel):
    accession_number: str
    form_type: str
    amendment_type: str
    institution_cik: str
    institution_name: str
    xml_url: str
    xml_xpath: str
    issuer_name: str
    title_of_class: str
    cusip: str
    issuer_ticker: str | None = None
    value_usd: str
    shares_or_prn_amt: str
    amt_type: str
    put_call: str | None = None
    period_of_report: date
    filing_date: date
    public_confirmed_at: datetime | None = None
    available_at: datetime
    prior_period_of_report: date | None = None
    prior_shares: str | None = None
    qoq_shares_change: str | None = None
    qoq_pct_change: str | None = None
    comparable: bool = False
    hold_reason: str | None = None


class InstitutionalHoldingsResponse(BaseModel):
    ticker: str
    as_of: datetime | None = None
    currency: str = "USD"
    items: list[InstitutionalHoldingItem] = Field(default_factory=list)


class DlqEventItem(BaseModel):
    id: int
    raw_queue_id: int | None = None
    source: str
    error_type: str
    error_detail: str
    payload_json: dict[str, Any] = Field(default_factory=dict)
    reprocessed_at: datetime | None = None
    created_at: datetime


class DlqListResponse(BaseModel):
    items: list[DlqEventItem] = Field(default_factory=list)
    total_unprocessed: int = 0


class DlqReprocessResponse(BaseModel):
    dlq_id: int
    requeued: int
    trace_id: str


class WatchlistCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=64)
    description: str | None = Field(default=None, max_length=255)
    is_default: bool = False


class WatchlistItemAddRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=32)
    market: str | None = Field(default=None, max_length=8)
    priority: int = Field(default=3, ge=1, le=5)
    alert_min_importance: int = Field(default=60, ge=0, le=100)
    note: str | None = Field(default=None, max_length=255)


class WatchlistItemView(BaseModel):
    entity_id: int
    market: str
    primary_code: str
    name_ko: str | None = None
    name_en: str | None = None
    bt2_group_id: str | None = None
    bt2_group_name: str | None = None
    priority: int
    alert_min_importance: int
    note: str | None = None
    added_at: datetime


class WatchlistResponse(BaseModel):
    id: int
    name: str
    description: str | None = None
    is_default: bool
    items: list[WatchlistItemView] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class WatchlistListResponse(BaseModel):
    items: list[WatchlistResponse] = Field(default_factory=list)


class RelatedGroupLink(BaseModel):
    kr_bt2_group_id: str
    kr_group_name: str | None = None
    relation_note: str | None = None
    weight: int = 1


class StockDossierResponse(BaseModel):
    market: str
    primary_code: str
    name_ko: str | None = None
    name_en: str | None = None
    corp_code: str | None = None
    cik: str | None = None
    bt2_group_id: str | None = None
    bt2_group_name: str | None = None
    as_of: datetime | None = None
    related_groups: list[RelatedGroupLink] = Field(default_factory=list)
    timeline_items: list[EventItem] = Field(default_factory=list)
    insider_summary: InsiderTransactionsResponse | None = None
    institutional_holdings: InstitutionalHoldingsResponse | None = None
    citations: list[dict[str, Any]] = Field(default_factory=list)
    correction_warnings: list[str] = Field(default_factory=list)
    hold_reasons: list[str] = Field(default_factory=list)
    markdown_summary: str


class ResearchReportCreateRequest(BaseModel):
    report_kind: str = Field(
        default="CUSTOM",
        pattern="^(STOCK_DOSSIER|DAILY_BRIEFING|THEME_NOTE|CUSTOM)$",
    )
    subject_code: str | None = Field(default=None, max_length=32)
    trade_date: date | None = None
    title: str = Field(..., min_length=1, max_length=200)
    markdown_body: str = Field(..., min_length=1)
    citations_json: list[dict[str, Any]] = Field(default_factory=list)
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    author_app: str = Field(default="manual", max_length=64)
    as_of_at: datetime | None = None


class ResearchReportItem(BaseModel):
    id: int
    report_kind: str
    subject_code: str | None = None
    trade_date: date | None = None
    title: str
    markdown_body: str
    citations_json: list[dict[str, Any]] = Field(default_factory=list)
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    author_app: str
    version: int
    as_of_at: datetime | None = None
    created_at: datetime


class ResearchReportListResponse(BaseModel):
    items: list[ResearchReportItem] = Field(default_factory=list)
