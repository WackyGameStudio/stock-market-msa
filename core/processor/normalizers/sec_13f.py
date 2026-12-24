from datetime import UTC, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from core.processor.normalizers.base import NormalizedEvent
from core.processor.normalizers.sec_edgar import build_sec_archive_url

US_EASTERN = ZoneInfo("America/New_York")


class Sec13FNormalizer:
    source = "sec_13f"

    def normalize(
        self,
        payload: dict[str, Any],
        *,
        ingested_at: datetime,
        trace_id: UUID,
        raw_queue_id: int | None = None,
    ) -> NormalizedEvent:
        accession = str(payload.get("accession_number") or "").strip()
        form = str(payload.get("form") or "13F-HR").strip().upper()
        cik = str(payload.get("institution_cik") or payload.get("cik") or "").strip().zfill(10)
        filing_date = str(payload.get("filing_date") or "").strip()

        if not accession or not filing_date or not cik.strip("0"):
            raise ValueError(
                "Missing required SEC 13F fields: "
                "accession_number, institution_cik/cik, filing_date"
            )

        inst_name = str(
            payload.get("institution_name") or payload.get("company_name") or cik
        ).strip()
        period = str(payload.get("period_of_report") or "").strip()
        amend_type = str(payload.get("amendment_type") or "ORIGINAL").strip().upper()
        is_amend = form.endswith("/A")
        primary_doc = str(payload.get("primary_document") or "").strip()

        title = f"[{inst_name}] SEC {form} ({period or filing_date})"
        summary = (
            f"{inst_name} institutional holdings filing {form} ({amend_type}) "
            f"period={period or 'unknown'}"
        )
        tags = ["13F", "기관보유"]
        if is_amend:
            tags.append("정정공시")

        dt = datetime.strptime(filing_date[:10], "%Y-%m-%d").replace(tzinfo=US_EASTERN)
        published_at = dt.astimezone(UTC)
        canonical_url = str(
            payload.get("xml_url") or build_sec_archive_url(cik, accession, primary_doc)
        )

        return NormalizedEvent(
            event_kind="SEC_13F",
            source=self.source,
            source_event_id=accession,
            title=title,
            base_title=title,
            summary_snippet=summary[:300],
            canonical_url=canonical_url,
            published_at=published_at,
            ingested_at=ingested_at,
            importance_score=75 if is_amend else 70,
            importance_tags=tags,
            is_correction=is_amend,
            correction_type=amend_type if is_amend else None,
            cik=cik,
            entity_hints=[inst_name],
            provenance_json={
                "source_name": "SEC EDGAR 13F",
                "license": "public_filing",
                "institution_cik": cik,
                "institution_name": inst_name,
                "form": form,
                "amendment_type": amend_type,
                "period_of_report": period or None,
                "source_filing_date": filing_date[:10],
                "published_at_precision": "date_only",
                "accession_number": accession,
                "trace_id": str(trace_id),
                "raw_queue_id": raw_queue_id,
            },
        )
