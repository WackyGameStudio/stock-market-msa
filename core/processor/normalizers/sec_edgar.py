from datetime import UTC, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from core.processor.normalizers.base import NormalizedEvent

US_EASTERN = ZoneInfo("America/New_York")

SEC_8K_ITEM_LABELS: dict[str, tuple[str, int, str]] = {
    "1.01": ("중요계약 체결", 85, "중요계약"),
    "1.02": ("중요계약 종료", 80, "중요계약"),
    "2.01": ("자산 인수/처분", 85, "M&A"),
    "2.02": ("실적 발표", 90, "실적"),
    "2.03": ("직접 금융의무 발생", 75, "재무"),
    "2.05": ("구조조정/비용", 80, "구조조정"),
    "2.06": ("손상차손", 80, "재무"),
    "3.01": ("상장유지 통지", 85, "상장"),
    "4.01": ("감사인 변경", 80, "감사"),
    "4.02": ("과거 재무제표 정정", 90, "회계정정"),
    "5.01": ("경영권 변동", 90, "경영권"),
    "5.02": ("임원 변동", 80, "임원변동"),
    "7.01": ("Reg FD 공시", 70, "공시"),
    "8.01": ("기타 중요 이벤트", 65, "8-K"),
}


def build_sec_archive_url(cik: str, accession_number: str, primary_document: str = "") -> str:
    cik_num = str(int(cik)) if cik.isdigit() else cik.lstrip("0") or cik
    acc_nodash = accession_number.replace("-", "")
    if primary_document:
        return f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{primary_document}"
    return f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/"


def _normalize_items(raw_items: Any) -> list[str]:
    if isinstance(raw_items, str):
        return [part.strip() for part in raw_items.split(",") if part.strip()]
    if isinstance(raw_items, list):
        return [str(part).strip() for part in raw_items if str(part).strip()]
    return []


def _parse_filing_date(raw_date: str) -> datetime:
    cleaned = raw_date.strip()
    if len(cleaned) >= 10:
        dt = datetime.strptime(cleaned[:10], "%Y-%m-%d").replace(tzinfo=US_EASTERN)
        return dt.astimezone(UTC)
    raise ValueError(f"Invalid SEC filing_date: {raw_date!r}")


class SecEdgarNormalizer:
    source = "sec_edgar"

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        ingested_at: datetime,
        trace_id: UUID,
        raw_queue_id: int | None = None,
    ) -> NormalizedEvent:
        accession = str(payload.get("accession_number") or "").strip()
        form = str(payload.get("form") or "").strip().upper()
        cik = str(payload.get("cik") or "").strip().zfill(10)
        filing_date = str(payload.get("filing_date") or "").strip()

        if not accession or not form or not filing_date or not cik.strip("0"):
            raise ValueError(
                "Missing required SEC EDGAR fields: accession_number, form, cik, filing_date"
            )

        ticker = str(payload.get("ticker") or "").strip().upper() or None
        company_name = str(payload.get("company_name") or ticker or cik).strip()
        primary_document = str(payload.get("primary_document") or "").strip()
        items = _normalize_items(payload.get("items"))

        is_amendment = form.endswith("/A")
        base_form = form.removesuffix("/A")

        if base_form == "8-K":
            event_kind = "SEC_8K"
            score = 65
            tags: list[str] = ["8-K"]
            item_descriptions: list[str] = []
            for item_code in items:
                meta = SEC_8K_ITEM_LABELS.get(item_code)
                if meta:
                    label, weight, tag = meta
                    score = max(score, weight)
                    if tag not in tags:
                        tags.append(tag)
                    item_descriptions.append(f"{item_code}({label})")
                else:
                    item_descriptions.append(item_code)
            summary = (
                f"{company_name} SEC {form} — Items: {', '.join(item_descriptions)}"
                if item_descriptions
                else f"{company_name} SEC {form} filing"
            )
            title = (
                f"[{ticker or company_name}] SEC {form}: {', '.join(item_descriptions[:3])}"
                if item_descriptions
                else f"[{ticker or company_name}] SEC {form} filing"
            )
        elif base_form == "4":
            event_kind = "SEC_FORM4"
            score = 60
            tags = ["Form4", "인사이더"]
            title = f"[{ticker or company_name}] SEC Form {form} (Insider Transaction)"
            summary = f"{company_name} insider ownership change report ({form})"
        else:
            event_kind = f"SEC_{base_form}"
            score = 50
            tags = [base_form]
            title = f"[{ticker or company_name}] SEC {form} filing"
            summary = f"{company_name} SEC {form} filing"

        if is_amendment:
            score = min(100, score + 5)
            if "정정공시" not in tags:
                tags.append("정정공시")

        published_at = _parse_filing_date(filing_date)
        canonical_url = build_sec_archive_url(cik, accession, primary_document)

        return NormalizedEvent(
            event_kind=event_kind,
            source=self.source,
            source_event_id=accession,
            title=title,
            base_title=title,
            summary_snippet=summary[:300],
            canonical_url=canonical_url,
            published_at=published_at,
            ingested_at=ingested_at,
            importance_score=score,
            importance_tags=tags,
            is_correction=is_amendment,
            correction_type="AMENDMENT" if is_amendment else None,
            ticker=ticker,
            cik=cik,
            entity_hints=[hint for hint in (ticker, company_name) if hint],
            provenance_json={
                "source_name": "SEC EDGAR",
                "license": "public_filing",
                "cik": cik,
                "ticker": ticker,
                "form": form,
                "items": items,
                "accession_number": accession,
                "source_filing_date": filing_date,
                "published_at_precision": "date_only",
                "trace_id": str(trace_id),
                "raw_queue_id": raw_queue_id,
            },
        )
