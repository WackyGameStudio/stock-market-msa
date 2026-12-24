import asyncio
import json
from collections import deque
from collections.abc import AsyncIterator

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import exists, func, literal, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.cursor import decode_cursor, encode_cursor
from core.api.entitlements import (
    EntitlementPolicy,
    apply_event_entitlement,
    apply_events_entitlement,
    get_entitlement_policy,
)
from core.api.schemas import EventItem, LiveEventsResponse
from core.api.serializers import hydrate_events
from core.api.sse_hub import EventStreamHub
from core.shared.db import get_db_session
from core.shared.models import EntityMaster, EventEntityLink, MarketEvent

router = APIRouter(prefix="/v1/events", tags=["events"])

REPLAY_PAGE_SIZE = 200
MAX_SEEN_IDS = 4096


class _BoundedSeenSet:
    """Memory-bounded duplicate filter for long-lived SSE connections."""

    def __init__(self, maxlen: int = MAX_SEEN_IDS) -> None:
        self._order: deque[int] = deque()
        self._items: set[int] = set()
        self._maxlen = maxlen

    def __contains__(self, value: int) -> bool:
        return value in self._items

    def add(self, value: int) -> None:
        if value in self._items:
            return
        if len(self._order) >= self._maxlen:
            evicted = self._order.popleft()
            self._items.discard(evicted)
        self._order.append(value)
        self._items.add(value)


def _event_matches_filter(
    item: EventItem,
    *,
    event_kind: str | None,
    min_importance: int | None,
    include_duplicates: bool,
) -> bool:
    if not include_duplicates and not item.is_cluster_primary:
        return False
    if event_kind and item.event_kind != event_kind:
        return False
    return not (min_importance is not None and item.importance_score < min_importance)


def _sse_seq(item: EventItem) -> int:
    return item.publish_seq if item.publish_seq is not None else item.id


def _format_sse(item: EventItem, *, event_name: str = "market_event") -> str:
    payload = json.dumps(item.model_dump(mode="json"), ensure_ascii=False)
    return f"id: {_sse_seq(item)}\nevent: {event_name}\ndata: {payload}\n\n"


def _format_resync(reason: str, *, last_seq: int | None = None) -> str:
    payload = json.dumps({"reason": reason, "last_seq": last_seq}, ensure_ascii=False)
    return f"event: resync_required\ndata: {payload}\n\n"


@router.get("/live", response_model=LiveEventsResponse)
async def get_live_events(
    limit: int = Query(default=30, ge=1, le=100),
    cursor: str | None = Query(default=None),
    event_kind: str | None = Query(default=None),
    stock_code: str | None = Query(default=None),
    bt2_group_id: str | None = Query(default=None),
    min_importance: int | None = Query(default=None, ge=0, le=100),
    include_duplicates: bool = Query(default=False),
    policy: EntitlementPolicy = Depends(get_entitlement_policy),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> LiveEventsResponse:
    stmt = select(MarketEvent)

    if not include_duplicates:
        # Use `= true` literal (not `IS TRUE`) so PostgreSQL matches partial index predicate.
        stmt = stmt.where(MarketEvent.is_cluster_primary.op("=")(literal(True)))
    if event_kind:
        stmt = stmt.where(MarketEvent.event_kind == event_kind.strip().upper())
    if min_importance is not None:
        stmt = stmt.where(MarketEvent.importance_score >= min_importance)

    if stock_code or bt2_group_id:
        entity_conds = []
        if stock_code:
            code_clean = stock_code.strip().upper()
            entity_conds.append(EntityMaster.primary_code == code_clean)
        if bt2_group_id:
            entity_conds.append(EntityMaster.bt2_group_id == bt2_group_id.strip())
        link_exists = exists(
            select(literal(1))
            .select_from(EventEntityLink)
            .join(EntityMaster, EntityMaster.id == EventEntityLink.entity_id)
            .where(
                EventEntityLink.event_id == MarketEvent.id,
                or_(*entity_conds),
            )
        )
        stmt = stmt.where(link_exists)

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
    items = apply_events_entitlement(items, policy, endpoint="/v1/events/live")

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
    include_duplicates: bool = Query(default=False),
    last_event_id_query: int | None = Query(default=None, alias="last_event_id", ge=0),
    max_events: int | None = Query(default=None, ge=1, le=1000),
    max_replay: int = Query(default=1000, ge=1, le=5000),
    last_event_id_header: str | None = Header(default=None, alias="Last-Event-ID"),
    policy: EntitlementPolicy = Depends(get_entitlement_policy),  # noqa: B008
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
        seen_ids = _BoundedSeenSet()
        last_sent_seq = replay_after
        queue = hub.subscribe() if hub is not None else None
        seq_expr = func.coalesce(MarketEvent.publish_seq, MarketEvent.id)
        try:
            # 1. Paginated commit-ordered replay from DB when Last-Event-ID is provided
            if replay_after is not None:
                replay_cursor = replay_after
                replayed_count = 0
                while True:
                    remaining_budget = max_replay - replayed_count
                    if max_events is not None:
                        remaining_budget = min(remaining_budget, max_events - sent)
                    if remaining_budget <= 0:
                        break
                    page_limit = min(REPLAY_PAGE_SIZE, remaining_budget)

                    async with session_factory() as session:
                        replay_stmt = (
                            select(MarketEvent)
                            .where(seq_expr > replay_cursor)
                            .order_by(seq_expr.asc(), MarketEvent.id.asc())
                            .limit(page_limit + 1)
                        )
                        if not include_duplicates:
                            replay_stmt = replay_stmt.where(
                                MarketEvent.is_cluster_primary.op("=")(literal(True))
                            )
                        if normalized_kind:
                            replay_stmt = replay_stmt.where(
                                MarketEvent.event_kind == normalized_kind
                            )
                        if min_importance is not None:
                            replay_stmt = replay_stmt.where(
                                MarketEvent.importance_score >= min_importance
                            )
                        fetched_rows = list((await session.execute(replay_stmt)).scalars().all())
                        has_more_replay = len(fetched_rows) > page_limit
                        replay_rows = fetched_rows[:page_limit]
                        replay_items = await hydrate_events(session, replay_rows)

                    if not replay_items:
                        break

                    for item in replay_items:
                        item_seq = _sse_seq(item)
                        replay_cursor = item_seq
                        if item.id in seen_ids:
                            continue
                        seen_ids.add(item.id)
                        last_sent_seq = item_seq
                        yield _format_sse(apply_event_entitlement(item, policy))
                        sent += 1
                        replayed_count += 1
                        if max_events is not None and sent >= max_events:
                            return

                    if not has_more_replay:
                        break
                    if replayed_count >= max_replay:
                        yield _format_resync("replay_limit_exceeded", last_seq=last_sent_seq)
                        break

            if queue is None:
                return

            # 2. Live push loop via LISTEN/NOTIFY hub with overflow detection & 15s heartbeat
            while True:
                if await request.is_disconnected():
                    break
                if hub is not None and hub.consume_overflow(queue):
                    yield _format_resync("hub_buffer_overflow", last_seq=last_sent_seq)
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
                    include_duplicates=include_duplicates,
                ):
                    continue
                seen_ids.add(item.id)
                last_sent_seq = _sse_seq(item)
                yield _format_sse(apply_event_entitlement(item, policy))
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
