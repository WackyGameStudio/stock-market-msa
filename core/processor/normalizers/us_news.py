from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from uuid import UUID

from core.collectors.kr_news import canonicalize_url, make_news_event_id
from core.processor.normalizers.base import NormalizedEvent
from core.processor.normalizers.kr_news import clean_html_text, truncate_snippet

_US_IMPORTANCE_RULES: tuple[tuple[str, int, str], ...] = (
    ("earnings", 75, "실적"),
    ("guidance", 75, "가이던스"),
    ("fed", 75, "연준"),
    ("fomc", 80, "연준"),
    ("tariff", 75, "관세"),
    ("nvidia", 70, "AI"),
    ("hbm", 75, "HBM"),
    ("semiconductor", 65, "반도체"),
    ("ai chip", 75, "AI"),
    ("acquisition", 75, "M&A"),
    ("merger", 75, "M&A"),
    ("downgrade", 70, "투자의견"),
    ("upgrade", 65, "투자의견"),
)


def _parse_us_published(payload: dict[str, Any], *, fallback: datetime) -> datetime:
    unix_ts = payload.get("datetime")
    if isinstance(unix_ts, (int, float)) and unix_ts > 0:
        return datetime.fromtimestamp(float(unix_ts), tz=UTC)

    iso_val = str(payload.get("published_iso") or "").strip()
    if iso_val:
        try:
            dt = datetime.fromisoformat(iso_val.replace("Z", "+00:00"))
            return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        except ValueError:
            pass

    raw_val = str(payload.get("published") or "").strip()
    if raw_val:
        try:
            dt = parsedate_to_datetime(raw_val)
            return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        except (TypeError, ValueError):
            pass

    return fallback.replace(tzinfo=UTC) if fallback.tzinfo is None else fallback.astimezone(UTC)


def score_us_news(title: str, snippet: str | None) -> tuple[int, list[str]]:
    haystack = f"{title} {snippet or ''}".lower()
    score = 40
    tags: list[str] = []
    for keyword, weight, tag in _US_IMPORTANCE_RULES:
        if keyword in haystack:
            score = max(score, weight)
            if tag not in tags:
                tags.append(tag)
    return score, tags


class UsNewsNormalizer:
    source = "us_news"

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        ingested_at: datetime,
        trace_id: UUID,
        raw_queue_id: int | None = None,
    ) -> NormalizedEvent:
        raw_title = str(payload.get("headline") or payload.get("title") or "")
        title = clean_html_text(raw_title)
        if not title:
            raise ValueError("Missing required us_news field: title/headline")

        feed_name = str(payload.get("source") or payload.get("feed_name") or "us_news").strip()
        raw_url = str(
            payload.get("canonical_url") or payload.get("url") or payload.get("link") or ""
        )
        canonical_url = canonicalize_url(raw_url) or None
        raw_id = str(payload.get("id") or payload.get("guid") or "").strip()

        source_event_id = (
            raw_id
            if raw_id and payload.get("provider") == "finnhub"
            else make_news_event_id(canonical_url or "", feed_name, raw_id, title)
        )
        snippet = truncate_snippet(str(payload.get("summary") or ""))
        published_at = _parse_us_published(payload, fallback=ingested_at)
        score, tags = score_us_news(title, snippet)

        ticker = str(payload.get("ticker") or "").strip().upper() or None
        related = str(payload.get("related") or "").strip()
        entity_hints = [hint.strip().upper() for hint in related.split(",") if hint.strip()]
        if ticker and ticker not in entity_hints:
            entity_hints.insert(0, ticker)

        return NormalizedEvent(
            event_kind="US_NEWS",
            source=self.source,
            source_event_id=source_event_id,
            title=title,
            base_title=title,
            summary_snippet=snippet,
            canonical_url=canonical_url,
            published_at=published_at,
            ingested_at=ingested_at,
            importance_score=score,
            importance_tags=tags,
            ticker=ticker,
            entity_hints=entity_hints,
            provenance_json={
                "source_name": feed_name,
                "provider": str(payload.get("provider") or "rss"),
                "license": str(payload.get("license_note") or "metadata_only"),
                "trace_id": str(trace_id),
                "raw_queue_id": raw_queue_id,
            },
        )
