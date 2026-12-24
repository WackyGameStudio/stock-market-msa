import re
from datetime import UTC, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from core.processor.normalizers.base import NormalizedEvent

KST = ZoneInfo("Asia/Seoul")

_CORRECTION_PREFIX_RE = re.compile(
    r"^\s*\[(?P<corr>기재정정|첨부정정|첨부추가|정정)\]\s*",
)

_IMPORTANCE_RULES: tuple[tuple[str, int, str], ...] = (
    ("단일판매", 85, "공급계약"),
    ("공급계약", 85, "공급계약"),
    ("유상증자", 85, "유상증자"),
    ("전환사채", 85, "CB"),
    ("신주인수권부사채", 85, "BW"),
    ("자기주식", 80, "자사주"),
    ("영업(잠정)실적", 80, "실적"),
    ("매출액또는손익구조", 80, "실적"),
    ("잠정실적", 80, "실적"),
    ("합병", 80, "M&A"),
    ("분할", 80, "분할"),
    ("최대주주변경", 80, "최대주주"),
    ("배당", 70, "배당"),
    ("감자", 80, "감자"),
)


def strip_dart_correction_prefix(title: str) -> tuple[str, bool, str | None]:
    """Strip OpenDART correction prefixes like '[기재정정]' from report titles."""
    cleaned = title.strip()
    match = _CORRECTION_PREFIX_RE.match(cleaned)
    if not match:
        return cleaned, False, None
    correction_type = match.group("corr")
    base_title = cleaned[match.end() :].strip()
    while (nested := _CORRECTION_PREFIX_RE.match(base_title)) is not None:
        base_title = base_title[nested.end() :].strip()
    return base_title, True, correction_type


def score_dart_disclosure(title: str, *, is_correction: bool) -> tuple[int, list[str]]:
    compact = title.replace(" ", "")
    score = 40
    tags: list[str] = []

    for keyword, weight, tag in _IMPORTANCE_RULES:
        if keyword in compact:
            score = max(score, weight)
            if tag not in tags:
                tags.append(tag)

    if is_correction:
        score = min(100, score + 5)
        if "정정공시" not in tags:
            tags.append("정정공시")

    return score, tags


def _parse_rcept_dt(raw_dt: str) -> datetime:
    cleaned = raw_dt.strip()
    if not re.fullmatch(r"\d{8}", cleaned):
        raise ValueError(f"Invalid OpenDART rcept_dt: {raw_dt!r}")
    dt_kst = datetime.strptime(cleaned, "%Y%m%d").replace(tzinfo=KST)
    return dt_kst.astimezone(UTC)


class DartNormalizer:
    source = "dart"

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        ingested_at: datetime,
        trace_id: UUID,
        raw_queue_id: int | None = None,
    ) -> NormalizedEvent:
        rcept_no = str(payload.get("rcept_no") or "").strip()
        report_nm = str(payload.get("report_nm") or "").strip()
        rcept_dt = str(payload.get("rcept_dt") or "").strip()

        if not rcept_no or not report_nm or not rcept_dt:
            raise ValueError("Missing required OpenDART fields: rcept_no, report_nm, rcept_dt")

        base_title, is_correction, correction_type = strip_dart_correction_prefix(report_nm)
        score, tags = score_dart_disclosure(report_nm, is_correction=is_correction)
        published_at = _parse_rcept_dt(rcept_dt)

        corp_code = str(payload.get("corp_code") or "").strip() or None
        stock_code = str(payload.get("stock_code") or "").strip() or None
        corp_name = str(payload.get("corp_name") or "").strip() or None
        flr_nm = str(payload.get("flr_nm") or "").strip() or None

        title = f"[{corp_name}] {report_nm}" if corp_name else report_nm
        summary_parts = [part for part in (corp_name, flr_nm, payload.get("rm")) if part]
        summary_snippet = (
            " | ".join(str(p).strip() for p in summary_parts if str(p).strip()) or None
        )

        entity_hints = [hint for hint in (corp_name, stock_code) if hint]

        return NormalizedEvent(
            event_kind="DART_FILING",
            source=self.source,
            source_event_id=rcept_no,
            title=title,
            base_title=base_title,
            summary_snippet=summary_snippet,
            canonical_url=f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcept_no}",
            published_at=published_at,
            ingested_at=ingested_at,
            importance_score=score,
            importance_tags=tags,
            is_correction=is_correction,
            correction_type=correction_type,
            corp_code=corp_code,
            stock_code=stock_code,
            entity_hints=entity_hints,
            provenance_json={
                "source_name": "OpenDART",
                "license": "public_disclosure",
                "corp_code": corp_code,
                "stock_code": stock_code,
                "corp_name": corp_name,
                "flr_nm": flr_nm,
                "rcept_no": rcept_no,
                "source_filing_date": rcept_dt,
                "published_at_precision": "date_only",
                "trace_id": str(trace_id),
                "raw_queue_id": raw_queue_id,
            },
        )
