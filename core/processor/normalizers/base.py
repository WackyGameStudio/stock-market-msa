from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class NormalizedEvent(BaseModel):
    event_kind: str
    source: str
    source_event_id: str
    title: str
    summary_snippet: str | None = None
    canonical_url: str | None = None
    published_at: datetime
    ingested_at: datetime
    importance_score: int = Field(default=0, ge=0, le=100)
    importance_tags: list[str] = Field(default_factory=list)
    is_correction: bool = False
    correction_type: str | None = None
    entity_hints: list[str] = Field(default_factory=list)
    provenance_json: dict[str, Any] = Field(default_factory=dict)
