from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.entitlements import (
    EntitlementPolicy,
    apply_events_entitlement,
    get_entitlement_policy,
)
from core.api.routers.insiders import get_stock_insiders
from core.api.routers.institutions import get_stock_institutions
from core.api.schemas import (
    RelatedGroupLink,
    ResearchReportCreateRequest,
    ResearchReportItem,
    ResearchReportListResponse,
    StockDossierResponse,
)
from core.api.serializers import hydrate_events
from core.shared.db import get_db_session
from core.shared.models import (
    EntityMaster,
    EventEntityLink,
    MarketEvent,
    ResearchReport,
    UsKrGroupMap,
)

router = APIRouter(prefix="/v1/reports", tags=["reports"])
_CORRELATED_US_SEC_KINDS = ("US_NEWS", "SEC_8K", "SEC_FORM4", "SEC_13F")


def _render_dossier_markdown(dossier: StockDossierResponse) -> str:
    display_name = dossier.name_ko or dossier.name_en or dossier.primary_code
    lines = [f"# [{dossier.market}:{dossier.primary_code}] {display_name} 리서치 패킷", ""]
    if dossier.as_of:
        lines.append(f"- 기준시각 (`as_of`): `{dossier.as_of.isoformat()}`")
    if dossier.bt2_group_name or dossier.bt2_group_id:
        lines.append(f"- 대표 그룹: {dossier.bt2_group_name or dossier.bt2_group_id}")
    if dossier.related_groups:
        rel = ", ".join(
            f"{g.kr_group_name or g.kr_bt2_group_id}(w={g.weight})" for g in dossier.related_groups
        )
        lines.append(f"- 연관 그룹/밸류체인: {rel}")
    lines.append("")

    lines.append("## 1. 최근 주요 이벤트")
    if not dossier.timeline_items:
        lines.append("- 해당 기간 이벤트 없음")
    else:
        for ev in dossier.timeline_items[:10]:
            corr = f"[{ev.correction_type}] " if ev.is_correction else ""
            lines.append(f"- [{ev.event_kind}] {corr}{ev.title} (중요도 {ev.importance_score})")
    lines.append("")

    lines.append("## 2. 내부자 거래 (SEC Form 4 / 4/A)")
    ins = dossier.insider_summary
    if ins is None or not ins.items:
        lines.append("- 내역 없음")
    else:
        lines.append(
            f"- 상태: **{ins.total_amount_status}** | 총액(USD): "
            f"{ins.total_amount_usd or '미확정'} | 확인 부분합: {ins.confirmed_subtotal_usd}"
        )
        for row in ins.items[:5]:
            lines.append(
                f"  - [{row.form_type}/{row.amendment_action}] {row.security_title} "
                f"({row.transaction_code or '-'}) {row.shares or '-'} {row.shares_unit}"
            )
    lines.append("")

    lines.append("## 3. 기관 보유 변동 (SEC 13F-HR / A)")
    inst = dossier.institutional_holdings
    if inst is None or not inst.items:
        lines.append("- 내역 없음")
    else:
        for row in inst.items[:5]:
            qoq = (
                f"QoQ {row.qoq_shares_change} ({row.qoq_pct_change or 'N/A'}%)"
                if row.comparable
                else f"비교보류:{row.hold_reason or '-'}"
            )
            lines.append(
                f"- {row.institution_name} ({row.period_of_report}): "
                f"{row.shares_or_prn_amt} {row.amt_type} | {qoq}"
            )
    lines.append("")

    if dossier.correction_warnings:
        lines.append("## 주의: 정정공시")
        for w in dossier.correction_warnings[:10]:
            lines.append(f"- {w}")
        lines.append("")

    if dossier.hold_reasons:
        lines.append("## 주의: 비교/집계 보류 사유")
        for r in dossier.hold_reasons[:10]:
            lines.append(f"- {r}")
    return "\n".join(lines).strip() + "\n"


@router.get("/stocks/{code}/dossier", response_model=StockDossierResponse)
async def get_stock_dossier(
    code: str,
    market: str | None = Query(default=None),
    days: int = Query(default=30, ge=1, le=365),
    limit: int = Query(default=20, ge=1, le=100),
    as_of: datetime | None = Query(default=None),  # noqa: B008
    include_derivatives: bool = Query(default=False),
    include_options: bool = Query(default=False),
    policy: EntitlementPolicy = Depends(get_entitlement_policy),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> StockDossierResponse:
    raw_code = code.strip().upper()
    if market:
        entity = (
            await session.execute(
                select(EntityMaster).where(
                    EntityMaster.entity_type == "STOCK",
                    EntityMaster.market == market.strip().upper(),
                    EntityMaster.primary_code == raw_code,
                )
            )
        ).scalar_one_or_none()
    else:
        default_market = "KR" if (len(raw_code) == 6 and raw_code.isdigit()) else "US"
        entity = (
            await session.execute(
                select(EntityMaster).where(
                    EntityMaster.entity_type == "STOCK",
                    EntityMaster.market == default_market,
                    EntityMaster.primary_code == raw_code,
                )
            )
        ).scalar_one_or_none()
        if entity is None:
            fallback_market = "US" if default_market == "KR" else "KR"
            entity = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.entity_type == "STOCK",
                        EntityMaster.market == fallback_market,
                        EntityMaster.primary_code == raw_code,
                    )
                )
            ).scalar_one_or_none()

    if entity is None:
        raise HTTPException(status_code=404, detail=f"Stock entity not found for code={raw_code!r}")

    effective_as_of = (
        (as_of.replace(tzinfo=UTC) if as_of.tzinfo is None else as_of.astimezone(UTC))
        if as_of is not None
        else None
    )
    ref_time = effective_as_of or datetime.now(tz=UTC)
    cutoff = ref_time - timedelta(days=days)

    # 1. Related groups (US -> KR supply-chain links or KR representative group)
    related_groups: list[RelatedGroupLink] = []
    if entity.market == "US":
        map_rows = (
            await session.execute(
                select(UsKrGroupMap, EntityMaster.name_ko)
                .outerjoin(
                    EntityMaster,
                    (EntityMaster.entity_type == "GROUP")
                    & (EntityMaster.primary_code == UsKrGroupMap.kr_bt2_group_id),
                )
                .where(UsKrGroupMap.us_entity_id == entity.id)
                .order_by(UsKrGroupMap.weight.desc(), UsKrGroupMap.kr_bt2_group_id.asc())
            )
        ).all()
        related_groups = [
            RelatedGroupLink(
                kr_bt2_group_id=m.kr_bt2_group_id,
                kr_group_name=name_ko,
                relation_note=m.relation_note,
                weight=m.weight,
            )
            for m, name_ko in map_rows
        ]
    elif entity.bt2_group_id:
        related_groups = [
            RelatedGroupLink(
                kr_bt2_group_id=entity.bt2_group_id,
                kr_group_name=entity.bt2_group_name,
                relation_note="Representative KR sector group",
                weight=5,
            )
        ]

    # 2. Timeline events (direct + correlated US/SEC group events for KR stocks)
    direct_rows = (
        await session.execute(
            select(EventEntityLink.event_id, EventEntityLink.published_at)
            .where(
                EventEntityLink.entity_id == entity.id,
                EventEntityLink.published_at >= cutoff,
                EventEntityLink.published_at <= ref_time,
            )
            .order_by(EventEntityLink.published_at.desc(), EventEntityLink.event_id.desc())
            .limit(limit)
        )
    ).all()
    merged: dict[int, datetime] = {int(r.event_id): r.published_at for r in direct_rows}

    if entity.market == "KR" and entity.bt2_group_id:
        group_entity_id = await session.scalar(
            select(EntityMaster.id).where(
                EntityMaster.entity_type == "GROUP",
                EntityMaster.primary_code == entity.bt2_group_id,
            )
        )
        if group_entity_id is not None:
            group_rows = (
                await session.execute(
                    select(EventEntityLink.event_id, EventEntityLink.published_at)
                    .join(MarketEvent, MarketEvent.id == EventEntityLink.event_id)
                    .where(
                        EventEntityLink.entity_id == group_entity_id,
                        EventEntityLink.published_at >= cutoff,
                        EventEntityLink.published_at <= ref_time,
                        MarketEvent.event_kind.in_(_CORRELATED_US_SEC_KINDS),
                    )
                    .order_by(EventEntityLink.published_at.desc(), EventEntityLink.event_id.desc())
                    .limit(limit)
                )
            ).all()
            for r in group_rows:
                eid = int(r.event_id)
                if eid not in merged:
                    merged[eid] = r.published_at

    top_ids = [
        eid
        for eid, _ts in sorted(merged.items(), key=lambda pair: (pair[1], pair[0]), reverse=True)[
            :limit
        ]
    ]
    timeline_items = []
    if top_ids:
        ev_stmt = select(MarketEvent).where(MarketEvent.id.in_(top_ids))
        if effective_as_of is not None:
            ev_stmt = ev_stmt.where(MarketEvent.ingested_at <= effective_as_of)
        fetched = (await session.execute(ev_stmt)).scalars().all()
        by_id = {ev.id: ev for ev in fetched}
        ordered = [by_id[eid] for eid in top_ids if eid in by_id]
        hydrated = await hydrate_events(session, ordered)
        timeline_items = apply_events_entitlement(
            hydrated, policy, endpoint="/v1/reports/stocks/{code}/dossier"
        )

    # 3. Form 4 / 13F sections for US tickers
    insider_resp = None
    inst_resp = None
    if entity.market == "US":
        insider_resp = await get_stock_insiders(
            code=entity.primary_code,
            days=min(365, max(90, days)),
            tx_code=None,
            as_of=effective_as_of,
            include_derivatives=include_derivatives,
            limit=50,
            session=session,
        )
        inst_resp = await get_stock_institutions(
            code=entity.primary_code,
            as_of=effective_as_of,
            include_options=include_options,
            split_adjusted=True,
            limit=50,
            session=session,
        )

    # 4. Aggregate citations, correction warnings, and hold reasons
    citations: list[dict] = []
    correction_warnings: list[str] = []
    hold_reasons: list[str] = []

    for ev in timeline_items:
        prov = ev.provenance_json or {}
        citations.append(
            {
                "kind": "event",
                "event_id": ev.id,
                "source": prov.get("source_name") or ev.source,
                "license_tier": prov.get("license_tier") or prov.get("license"),
                "canonical_url": ev.canonical_url,
                "published_at": ev.published_at.isoformat(),
                "ingested_at": ev.ingested_at.isoformat(),
            }
        )
        if ev.is_correction:
            correction_warnings.append(
                f"Event {ev.id} correction ({ev.linkage_status or 'UNLINKED'}): {ev.title}"
            )

    if insider_resp is not None:
        if insider_resp.total_amount_status == "UNDETERMINED":
            hold_reasons.append(
                f"FORM4_UNDETERMINED_TOTAL (unknown_price_count={insider_resp.unknown_price_count})"
            )
        for row in insider_resp.items:
            citations.append(
                {
                    "kind": "form4",
                    "accession_number": row.accession_number,
                    "xml_url": row.xml_url,
                    "xml_xpath": row.xml_xpath,
                    "filing_date": row.filing_date.isoformat(),
                }
            )
            if row.is_amendment:
                correction_warnings.append(
                    f"Form {row.form_type} {row.accession_number} action={row.amendment_action}"
                )

    if inst_resp is not None:
        for row in inst_resp.items:
            citations.append(
                {
                    "kind": "13f",
                    "accession_number": row.accession_number,
                    "institution_name": row.institution_name,
                    "xml_url": row.xml_url,
                    "xml_xpath": row.xml_xpath,
                    "period_of_report": row.period_of_report.isoformat(),
                }
            )
            if row.hold_reason:
                hold_reasons.append(
                    f"13F {row.institution_name} {row.period_of_report}: {row.hold_reason}"
                )

    dossier = StockDossierResponse(
        market=entity.market,
        primary_code=entity.primary_code,
        name_ko=entity.name_ko,
        name_en=entity.name_en,
        corp_code=entity.corp_code.strip() if entity.corp_code else None,
        cik=entity.cik.strip() if entity.cik else None,
        bt2_group_id=entity.bt2_group_id,
        bt2_group_name=entity.bt2_group_name,
        as_of=effective_as_of,
        related_groups=related_groups,
        timeline_items=timeline_items,
        insider_summary=insider_resp,
        institutional_holdings=inst_resp,
        citations=citations,
        correction_warnings=correction_warnings,
        hold_reasons=hold_reasons,
        markdown_summary="",
    )
    dossier.markdown_summary = _render_dossier_markdown(dossier)
    return dossier


@router.post("", response_model=ResearchReportItem, status_code=201)
async def create_research_report(
    payload: ResearchReportCreateRequest,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> ResearchReportItem:
    subject_code = payload.subject_code.strip().upper() if payload.subject_code else None
    max_ver = await session.scalar(
        select(func.max(ResearchReport.version)).where(
            ResearchReport.report_kind == payload.report_kind,
            ResearchReport.subject_code == subject_code,
            ResearchReport.trade_date == payload.trade_date,
        )
    )
    next_version = int(max_ver or 0) + 1
    row = ResearchReport(
        report_kind=payload.report_kind,
        subject_code=subject_code,
        trade_date=payload.trade_date,
        title=payload.title.strip(),
        markdown_body=payload.markdown_body,
        citations_json=payload.citations_json,
        metadata_json=payload.metadata_json,
        author_app=payload.author_app.strip() or "manual",
        version=next_version,
        as_of_at=payload.as_of_at,
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return ResearchReportItem(
        id=row.id,
        report_kind=row.report_kind,
        subject_code=row.subject_code,
        trade_date=row.trade_date,
        title=row.title,
        markdown_body=row.markdown_body,
        citations_json=list(row.citations_json or []),
        metadata_json=dict(row.metadata_json or {}),
        author_app=row.author_app,
        version=row.version,
        as_of_at=row.as_of_at,
        created_at=row.created_at,
    )


@router.get("", response_model=ResearchReportListResponse)
async def list_research_reports(
    report_kind: str | None = Query(default=None),
    subject_code: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> ResearchReportListResponse:
    stmt = (
        select(ResearchReport)
        .order_by(ResearchReport.created_at.desc(), ResearchReport.id.desc())
        .limit(limit)
    )
    if report_kind:
        stmt = stmt.where(ResearchReport.report_kind == report_kind.strip().upper())
    if subject_code:
        stmt = stmt.where(ResearchReport.subject_code == subject_code.strip().upper())
    rows = (await session.execute(stmt)).scalars().all()
    items = [
        ResearchReportItem(
            id=row.id,
            report_kind=row.report_kind,
            subject_code=row.subject_code,
            trade_date=row.trade_date,
            title=row.title,
            markdown_body=row.markdown_body,
            citations_json=list(row.citations_json or []),
            metadata_json=dict(row.metadata_json or {}),
            author_app=row.author_app,
            version=row.version,
            as_of_at=row.as_of_at,
            created_at=row.created_at,
        )
        for row in rows
    ]
    return ResearchReportListResponse(items=items)


@router.get("/{report_id}", response_model=ResearchReportItem)
async def get_research_report(
    report_id: int,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> ResearchReportItem:
    row = await session.get(ResearchReport, report_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"Research report not found: id={report_id}")
    return ResearchReportItem(
        id=row.id,
        report_kind=row.report_kind,
        subject_code=row.subject_code,
        trade_date=row.trade_date,
        title=row.title,
        markdown_body=row.markdown_body,
        citations_json=list(row.citations_json or []),
        metadata_json=dict(row.metadata_json or {}),
        author_app=row.author_app,
        version=row.version,
        as_of_at=row.as_of_at,
        created_at=row.created_at,
    )
