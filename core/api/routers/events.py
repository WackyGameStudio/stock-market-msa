import asyncio
import json
from collections.abc import AsyncIterator

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import and_, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.cursor import decode_cursor, encode_cursor
from core.api.schemas import EventItem, LiveEventsResponse
from core.api.serializers import hydrate_events
from core.api.sse_hub import EventStreamHub
from core.shared.db import get_db_session
from core.shared.models import EntityMaster, EventEntityLink, MarketEvent

router = APIRouter(prefix="/v1/events", tags=["events"])


def _event_matches_filter(
    item: EventItem,
    *,
    event_kind: str | None,
    min_importance: int | None,
) -> bool:
    if event_kind and item.event_kind != event_kind:
        return False
    return not (min_importance is not None and item.importance_score < min_importance)


def _format_sse(item: EventItem) -> str:
    payload = json.dumps(item.model_dump(mode="json"), ensure_ascii=False)
    return f"id: {item.id}\nevent: market_event\ndata: {payload}\n\n"


@router.get("/live", response_model=LiveEventsResponse)
async def get_live_events(
    limit: int = Query(default=30, ge=1, le=100),
    cursor: str | None = Query(default=None),
    event_kind: str | None = Query(default=None),
    stock_code: str | None = Query(default=None),
    bt2_group_id: str | None = Query(default=None),
    min_importance: int | None = Query(default=None, ge=0, le=100),
    include_duplicates: bool = Query(default=False),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> LiveEventsResponse:
    stmt = select(MarketEvent)

    if not include_duplicates:
        stmt = stmt.where(MarketEvent.is_cluster_primary.is_(True))
    if event_kind:
        stmt = stmt.where(MarketEvent.event_kind == event_kind.strip().upper())
    if min_importance is not None:
        stmt = stmt.where(MarketEvent.importance_score >= min_importance)

    if stock_code or bt2_group_id:
        entity_conds = []
        if stock_code:
            entity_conds.append(
                and_(EntityMaster.market == "KR", EntityMaster.primary_code == stock_code.strip())
            )
        if bt2_group_id:
            entity_conds.append(EntityMaster.bt2_group_id == bt2_group_id.strip())
        subq = (
            select(EventEntityLink.event_id)
            .join(EntityMaster, EntityMaster.id == EventEntityLink.entity_id)
            .where(or_(*entity_conds))
        )
        stmt = stmt.where(MarketEvent.id.in_(subq))

    if cursor:
        try:
            cursor_dt, cursor_id = decode_cursor(cursor)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        stmt = stmt.where(tuple_(MarketEvent.published_at, MarketEvent.id) < (cursor_dt, cursor_id))

    stmt = stmt.order_by(MarketEvent.published_at.desc(), MarketEvent.id.desc()).limit(limit + 1)
    rows = list((await session.execute(stmt)).scalars().all())

    has_more = len(rows) > limit
    page_rows = rows[:limit]
    items = await hydrate_events(session, page_rows)

    next_cursor = None
    if has_more and page_rows:
        tail = page_rows[-1]
        next_cursor = encode_cursor(tail.published_at, tail.id)

    return LiveEventsResponse(items=items, next_cursor=next_cursor, has_more=has_more)


@router.get("/stream")
async def stream_events(
    request: Request,
    event_kind: str | None = Query(default=None),
    min_importance: int | None = Query(default=None, ge=0, le=100),
    last_event_id_query: int | None = Query(default=None, alias="last_event_id", ge=0),
    max_events: int | None = Query(default=None, ge=1, le=100),
    last_event_id_header: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    normalized_kind = event_kind.strip().upper() if event_kind else None
    replay_after: int | None = last_event_id_query
    if replay_after is None and last_event_id_header:
        try:
            replay_after = int(last_event_id_header.strip())
        except ValueError:
            replay_after = None

    hub: EventStreamHub | None = getattr(request.app.state, "sse_hub", None)
    session_factory = request.app.state.session_factory

    async def event_generator() -> AsyncIterator[str]:
        sent = 0
        seen_ids: set[int] = set()
        queue = hub.subscribe() if hub is not None else None
        try:
            # 1. Replay missed events from DB when Last-Event-ID is provided
            if replay_after is not None:
                async with session_factory() as session:
                    replay_stmt = (
                        select(MarketEvent)
                        .where(MarketEvent.id > replay_after)
                        .order_by(MarketEvent.id.asc())
                        .limit(200)
                    )
                    if normalized_kind:
                        replay_stmt = replay_stmt.where(MarketEvent.event_kind == normalized_kind)
                    if min_importance is not None:
                        replay_stmt = replay_stmt.where(
                            MarketEvent.importance_score >= min_importance
                        )
                    replay_rows = list((await session.execute(replay_stmt)).scalars().all())
                    replay_items = await hydrate_events(session, replay_rows)

                for item in replay_items:
                    if item.id in seen_ids:
                        continue
                    seen_ids.add(item.id)
                    yield _format_sse(item)
                    sent += 1
                    if max_events is not None and sent >= max_events:
                        return

            if queue is None:
                return

            # 2. Live push loop via LISTEN/NOTIFY hub with 15s heartbeat
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event_id = await asyncio.wait_for(queue.get(), timeout=15.0)
                except TimeoutError:
                    yield ": heartbeat\n\n"
                    continue

                if event_id in seen_ids:
                    continue

                async with session_factory() as session:
                    row = await session.get(MarketEvent, event_id)
                    if row is None:
                        continue
                    items = await hydrate_events(session, [row])

                if not items:
                    continue
                item = items[0]
                if not _event_matches_filter(
                    item,
                    event_kind=normalized_kind,
                    min_importance=min_importance,
                ):
                    continue
                seen_ids.add(item.id)
                yield _format_sse(item)
                sent += 1
                if max_events is not None and sent >= max_events:
                    return
        finally:
            if hub is not None and queue is not None:
                hub.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
