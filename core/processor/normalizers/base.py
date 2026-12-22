from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from pydantic import BaseModel, Field


class NormalizedEvent(BaseModel):
    event_kind: str
    source: str
    source_event_id: str
    title: str
    base_title: str | None = None
    summary_snippet: str | None = None
    canonical_url: str | None = None
    published_at: datetime
    ingested_at: datetime
    importance_score: int = Field(default=0, ge=0, le=100)
    importance_tags: list[str] = Field(default_factory=list)
    is_correction: bool = False
    correction_type: str | None = None
    corp_code: str | None = None
    stock_code: str | None = None
    ticker: str | None = None
    cik: str | None = None
    entity_hints: list[str] = Field(default_factory=list)
    provenance_json: dict[str, Any] = Field(default_factory=dict)


class BaseNormalizer(Protocol):
    source: str

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        ingested_at: datetime,
        trace_id: UUID,
        raw_queue_id: int | None = None,
    ) -> NormalizedEvent: ...


_NORMALIZER_REGISTRY: dict[str, BaseNormalizer] = {}


def register_normalizer(normalizer: BaseNormalizer) -> None:
    _NORMALIZER_REGISTRY[normalizer.source] = normalizer


def get_normalizer(source: str) -> BaseNormalizer:
    key = source.strip().lower()
    if key not in _NORMALIZER_REGISTRY:
        raise ValueError(f"Unsupported source normalizer: {source!r}")
    return _NORMALIZER_REGISTRY[key]


def registered_sources() -> tuple[str, ...]:
    return tuple(sorted(_NORMALIZER_REGISTRY.keys()))
