import html
import re
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from uuid import UUID

from core.collectors.kr_news import canonicalize_url, make_news_event_id
from core.processor.normalizers.base import NormalizedEvent

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
MAX_SNIPPET_LENGTH = 300

_NEWS_IMPORTANCE_RULES: tuple[tuple[str, int, str], ...] = (
    ("단독", 75, "단독"),
    ("속보", 70, "속보"),
    ("공급계약", 80, "공급계약"),
    ("수주", 75, "수주"),
    ("유상증자", 80, "유상증자"),
    ("전환사채", 75, "CB"),
    ("m&a", 75, "M&A"),
    ("인수", 70, "M&A"),
    ("상한가", 70, "상한가"),
    ("하한가", 70, "하한가"),
    ("실적", 65, "실적"),
    ("특징주", 60, "특징주"),
)


def clean_html_text(raw: str) -> str:
    unescaped = html.unescape(raw)
    without_tags = _HTML_TAG_RE.sub(" ", unescaped)
    return _WHITESPACE_RE.sub(" ", without_tags).strip()


def truncate_snippet(text: str, max_length: int = MAX_SNIPPET_LENGTH) -> str | None:
    cleaned = clean_html_text(text)
    if not cleaned:
        return None
    if len(cleaned) <= max_length:
        return cleaned
    return f"{cleaned[: max_length - 1].rstrip()}…"


def _parse_news_published(payload: dict[str, Any], *, fallback: datetime) -> datetime:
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


def score_kr_news(title: str, snippet: str | None) -> tuple[int, list[str]]:
    haystack = f"{title} {snippet or ''}".lower()
    score = 35
    tags: list[str] = []

    for keyword, weight, tag in _NEWS_IMPORTANCE_RULES:
        if keyword in haystack:
            score = max(score, weight)
            if tag not in tags:
                tags.append(tag)

    return score, tags


class KrNewsNormalizer:
    source = "kr_news"

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        ingested_at: datetime,
        trace_id: UUID,
        raw_queue_id: int | None = None,
    ) -> NormalizedEvent:
        raw_title = str(payload.get("title") or "")
        title = clean_html_text(raw_title)
        if not title:
            raise ValueError("Missing required kr_news field: title")

        feed_name = str(payload.get("feed_name") or "kr_rss").strip()
        raw_url = str(payload.get("canonical_url") or payload.get("link") or "").strip()
        canonical_url = canonicalize_url(raw_url) or None
        guid = str(payload.get("guid") or "").strip()

        source_event_id = make_news_event_id(canonical_url or "", feed_name, guid, title)
        snippet = truncate_snippet(str(payload.get("summary") or ""))
        published_at = _parse_news_published(payload, fallback=ingested_at)
        score, tags = score_kr_news(title, snippet)

        return NormalizedEvent(
            event_kind="KR_NEWS",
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
            provenance_json={
                "source_name": feed_name,
                "license": str(payload.get("license_note") or "rss_metadata_only"),
                "feed_url": payload.get("feed_url"),
                "trace_id": str(trace_id),
                "raw_queue_id": raw_queue_id,
            },
        )
