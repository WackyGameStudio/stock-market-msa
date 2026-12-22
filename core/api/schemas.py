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
    generated_at: datetime


class StockTimelineResponse(BaseModel):
    stock_code: str
    name_ko: str | None = None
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


class PipelineHealthResponse(BaseModel):
    status: str
    db: str
    trace_id: str
    source_freshness: dict[str, datetime] = Field(default_factory=dict)
    queue_pending: int = 0
    queue_failed: int = 0
    dlq_unprocessed: int = 0
    recent_batch_runs: list[BatchRunSummary] = Field(default_factory=list)
