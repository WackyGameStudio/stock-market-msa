import argparse
import asyncio
import re
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.db import create_engine, create_session_factory

_EXEC_TIME_RE = re.compile(r"Execution Time:\s*([0-9.]+)\s*ms")
_PLAN_TIME_RE = re.compile(r"Planning Time:\s*([0-9.]+)\s*ms")
_SCAN_TYPE_RE = re.compile(
    r"(Index Only Scan|Index Scan|Bitmap Heap Scan|Bitmap Index Scan|Seq Scan)"
)


@dataclass(frozen=True, slots=True)
class QueryPlanResult:
    name: str
    variant: str
    execution_ms: float
    planning_ms: float
    primary_scan: str
    plan_text: str


def parse_execution_time_ms(plan_text: str) -> float:
    match = _EXEC_TIME_RE.search(plan_text)
    return float(match.group(1)) if match else 0.0


def parse_planning_time_ms(plan_text: str) -> float:
    match = _PLAN_TIME_RE.search(plan_text)
    return float(match.group(1)) if match else 0.0


def detect_primary_scan(plan_text: str) -> str:
    scans = _SCAN_TYPE_RE.findall(plan_text)
    if not scans:
        return "Unknown"
    return " -> ".join(dict.fromkeys(scans[:3]))


def render_markdown_report(
    results: list[QueryPlanResult],
    *,
    events: int,
    queue_rows: int,
    dlq_rows: int,
) -> str:
    lines = [
        f"### Synthetic Dataset: {events:,} events | {queue_rows:,} queue | {dlq_rows:,} DLQ",
        "",
        "| Benchmark | Variant | Scan Type | Planning (ms) | Execution (ms) |",
        "|---|---|---|---:|---:|",
    ]
    for res in results:
        lines.append(
            f"| {res.name} | {res.variant} | `{res.primary_scan}` | "
            f"{res.planning_ms:.3f} | {res.execution_ms:.3f} |"
        )
    lines.append("")
    for res in results:
        lines.append(f"#### {res.name} — {res.variant}")
        lines.append("```text")
        lines.append(res.plan_text)
        lines.append("```")
        lines.append("")
    return "\n".join(lines).strip()


async def seed_synthetic_dataset(
    session: AsyncSession,
    *,
    events: int = 60000,
    queue_rows: int = 30000,
    dlq_rows: int = 5000,
) -> int:
    """Bulk-seed realistic skewed data via generate_series and run ANALYZE."""
    await session.execute(
        text(
            "TRUNCATE TABLE event_entity_links, dlq_events, market_events, "
            "raw_ingest_queue, entity_alias, us_kr_group_map, entity_master "
            "RESTART IDENTITY CASCADE"
        )
    )

    # Seed 50 representative KR stocks so entity_id selectivity is realistic
    await session.execute(
        text(
            """
            INSERT INTO entity_master (entity_type, market, primary_code, name_ko, bt2_group_id)
            SELECT
                'STOCK',
                'KR',
                lpad((100000 + g)::text, 6, '0'),
                '종목' || g::text,
                'grp_' || (g % 5)::text
            FROM generate_series(1, 50) AS g
            """
        )
    )
    target_entity_id = int(
        await session.scalar(text("SELECT id FROM entity_master ORDER BY id ASC LIMIT 1")) or 1
    )

    # Seed market_events (75% primary, ~2% containing '반도체')
    await session.execute(
        text(
            """
            INSERT INTO market_events (
                event_kind, source, source_event_id, title, summary_snippet,
                published_at, ingested_at, processed_at,
                importance_score, importance_tags, dedup_cluster_id, is_cluster_primary,
                is_correction, provenance_json
            )
            SELECT
                CASE WHEN g % 5 = 0 THEN 'DART_FILING' ELSE 'KR_NEWS' END,
                CASE WHEN g % 5 = 0 THEN 'dart' ELSE 'kr_news' END,
                'bench_evt_' || g::text,
                CASE
                    WHEN g % 50 = 0 THEN '삼성전자 차세대 반도체 HBM 공급계약 확대 이슈 ' || g::text
                    ELSE '시장 종합 헤드라인 테스트 기사 번호 ' || g::text
                END,
                'Benchmark snippet ' || g::text,
                TIMESTAMPTZ '2026-12-01 00:00:00+00' + (g * INTERVAL '15 seconds'),
                TIMESTAMPTZ '2026-12-01 00:00:05+00' + (g * INTERVAL '15 seconds'),
                TIMESTAMPTZ '2026-12-01 00:00:06+00' + (g * INTERVAL '15 seconds'),
                (g % 100)::smallint,
                CASE
                    WHEN g % 50 = 0 THEN ARRAY['반도체', '공급계약']::text[]
                    ELSE ARRAY[]::text[]
                END,
                'cluster_' || (g / 2)::text,
                (g % 4 <> 0),
                false,
                '{}'::jsonb
            FROM generate_series(1, :n) AS g
            """
        ),
        {"n": events},
    )

    # Seed event_entity_links with denormalized published_at matching market_events
    await session.execute(
        text(
            """
            INSERT INTO event_entity_links (
                event_id, entity_id, published_at, match_method, confidence
            )
            SELECT
                m.id,
                (:base_entity + ((m.id - 1) % 50)),
                m.published_at,
                'EXACT_NAME',
                0.95
            FROM market_events AS m
            """
        ),
        {"base_entity": target_entity_id},
    )

    # Seed raw_ingest_queue (99.5% DONE, 0.5% PENDING)
    await session.execute(
        text(
            """
            INSERT INTO raw_ingest_queue (
                source, source_event_id, payload_json, status, trace_id, ingested_at, processed_at
            )
            SELECT
                CASE WHEN g % 2 = 0 THEN 'dart' ELSE 'kr_news' END,
                'bench_q_' || g::text,
                jsonb_build_object('seq', g),
                CASE WHEN g % 200 = 0 THEN 'PENDING' ELSE 'DONE' END,
                gen_random_uuid(),
                TIMESTAMPTZ '2026-12-01 00:00:00+00' + (g * INTERVAL '10 seconds'),
                CASE
                    WHEN g % 200 = 0 THEN NULL
                    ELSE TIMESTAMPTZ '2026-12-01 00:00:02+00' + (g * INTERVAL '10 seconds')
                END
            FROM generate_series(1, :n) AS g
            """
        ),
        {"n": queue_rows},
    )

    # Seed dlq_events (98% reprocessed, 2% unprocessed)
    await session.execute(
        text(
            """
            INSERT INTO dlq_events (
                source, error_type, error_detail, payload_json, reprocessed_at, created_at
            )
            SELECT
                'kr_news',
                'ValueError',
                'benchmark sample error',
                jsonb_build_object('seq', g),
                CASE
                    WHEN g % 50 = 0 THEN NULL
                    ELSE TIMESTAMPTZ '2026-12-02 00:00:00+00' + (g * INTERVAL '1 minute')
                END,
                TIMESTAMPTZ '2026-12-01 00:00:00+00' + (g * INTERVAL '1 minute')
            FROM generate_series(1, :n) AS g
            """
        ),
        {"n": dlq_rows},
    )

    await session.execute(text("ANALYZE"))
    return target_entity_id


async def _explain(
    session: AsyncSession,
    *,
    name: str,
    variant: str,
    sql: str,
    params: dict[str, Any] | None = None,
    disable_indexes: bool = False,
) -> QueryPlanResult:
    if disable_indexes:
        await session.execute(text("SET LOCAL enable_indexscan = off"))
        await session.execute(text("SET LOCAL enable_bitmapscan = off"))
        await session.execute(text("SET LOCAL enable_indexonlyscan = off"))
    try:
        rows = (
            await session.execute(text(f"EXPLAIN (ANALYZE, BUFFERS) {sql}"), params or {})
        ).all()
        plan_text = "\n".join(str(r[0]) for r in rows)
    finally:
        if disable_indexes:
            await session.execute(text("SET LOCAL enable_indexscan = on"))
            await session.execute(text("SET LOCAL enable_bitmapscan = on"))
            await session.execute(text("SET LOCAL enable_indexonlyscan = on"))

    return QueryPlanResult(
        name=name,
        variant=variant,
        execution_ms=parse_execution_time_ms(plan_text),
        planning_ms=parse_planning_time_ms(plan_text),
        primary_scan=detect_primary_scan(plan_text),
        plan_text=plan_text,
    )


async def run_benchmarks(
    session: AsyncSession,
    *,
    target_entity_id: int,
    offset_depth: int,
) -> list[QueryPlanResult]:
    # Pick the exact row immediately BEFORE OFFSET :depth so OFFSET and Keyset return identical IDs.
    anchor_offset = max(0, offset_depth - 1) if offset_depth > 0 else 0
    anchor = (
        await session.execute(
            text(
                """
                SELECT published_at, id
                FROM market_events
                WHERE is_cluster_primary = TRUE
                ORDER BY published_at DESC, id DESC
                OFFSET :depth LIMIT 1
                """
            ),
            {"depth": anchor_offset},
        )
    ).first()
    assert anchor is not None, "Benchmark dataset is empty"
    cursor_dt, cursor_id = anchor

    results: list[QueryPlanResult] = []

    # 1. Offset vs Keyset Cursor (with is_cluster_primary partial index)
    offset_sql = (
        "SELECT id, title, published_at FROM market_events "
        "WHERE is_cluster_primary = TRUE "
        f"ORDER BY published_at DESC, id DESC OFFSET {offset_depth} LIMIT 30"
    )
    keyset_sql = (
        "SELECT id, title, published_at FROM market_events "
        "WHERE is_cluster_primary = TRUE "
        "AND (published_at, id) < (:cursor_dt, :cursor_id) "
        "ORDER BY published_at DESC, id DESC LIMIT 30"
    )
    if offset_depth > 0:
        offset_ids = list((await session.scalars(text(offset_sql))).all())
        keyset_ids = list(
            (
                await session.scalars(
                    text(keyset_sql),
                    {"cursor_dt": cursor_dt, "cursor_id": cursor_id},
                )
            ).all()
        )
        assert offset_ids == keyset_ids, (
            f"OFFSET/Keyset mismatch: offset={offset_ids[:5]} keyset={keyset_ids[:5]}"
        )
    results.append(
        await _explain(
            session, name="1. Pagination", variant=f"OFFSET {offset_depth}", sql=offset_sql
        )
    )
    results.append(
        await _explain(
            session,
            name="1. Pagination",
            variant="Keyset Cursor (partial idx)",
            sql=keyset_sql,
            params={"cursor_dt": cursor_dt, "cursor_id": cursor_id},
        )
    )

    # 2. Stock Timeline join (entity_id, published_at DESC, event_id DESC)
    timeline_sql = (
        "SELECT m.id, m.title, l.published_at "
        "FROM event_entity_links l "
        "JOIN market_events m ON m.id = l.event_id "
        "WHERE l.entity_id = :entity_id "
        "ORDER BY l.published_at DESC, l.event_id DESC LIMIT 30"
    )
    results.append(
        await _explain(
            session,
            name="2. Stock Timeline",
            variant="No Index (Seq Scan)",
            sql=timeline_sql,
            params={"entity_id": target_entity_id},
            disable_indexes=True,
        )
    )
    results.append(
        await _explain(
            session,
            name="2. Stock Timeline",
            variant="Composite DESC Index",
            sql=timeline_sql,
            params={"entity_id": target_entity_id},
        )
    )

    # 3. pg_trgm GIN ILIKE search
    trgm_sql = "SELECT id, title FROM market_events WHERE title ILIKE '%반도체%' LIMIT 30"
    results.append(
        await _explain(
            session,
            name="3. Title Search",
            variant="No Index (Seq Scan)",
            sql=trgm_sql,
            disable_indexes=True,
        )
    )
    results.append(
        await _explain(
            session,
            name="3. Title Search",
            variant="pg_trgm GIN Index",
            sql=trgm_sql,
        )
    )

    # 4a. Partial index on raw_ingest_queue PENDING
    queue_sql = (
        "SELECT id, source FROM raw_ingest_queue "
        "WHERE status = 'PENDING' ORDER BY available_at ASC, id ASC LIMIT 20"
    )
    results.append(
        await _explain(
            session,
            name="4a. Queue PENDING",
            variant="No Index (Seq Scan)",
            sql=queue_sql,
            disable_indexes=True,
        )
    )
    results.append(
        await _explain(
            session,
            name="4a. Queue PENDING",
            variant="Partial Index",
            sql=queue_sql,
        )
    )

    # 4b. Partial index on unprocessed dlq_events
    dlq_sql = (
        "SELECT id, source FROM dlq_events "
        "WHERE reprocessed_at IS NULL ORDER BY created_at DESC LIMIT 20"
    )
    results.append(
        await _explain(
            session,
            name="4b. DLQ Unprocessed",
            variant="No Index (Seq Scan)",
            sql=dlq_sql,
            disable_indexes=True,
        )
    )
    results.append(
        await _explain(
            session,
            name="4b. DLQ Unprocessed",
            variant="Partial Index",
            sql=dlq_sql,
        )
    )

    # 5. Real API /v1/events/live query (= true literal matches partial index)
    real_live_sql = (
        "SELECT id, title, published_at FROM market_events "
        "WHERE is_cluster_primary = true "
        "ORDER BY published_at DESC, id DESC LIMIT 30"
    )
    results.append(
        await _explain(
            session,
            name="5. Real API /events/live",
            variant="= true (partial idx)",
            sql=real_live_sql,
        )
    )

    # 6. Real API /v1/stocks/{code}/timeline leg 1 (no DISTINCT, no Incremental Sort)
    real_tl_sql = (
        "SELECT event_id, published_at FROM event_entity_links "
        "WHERE entity_id = :entity_id "
        "ORDER BY published_at DESC, event_id DESC LIMIT 30"
    )
    results.append(
        await _explain(
            session,
            name="6. Real API /stocks/timeline",
            variant="Leg 1 Index Only Scan",
            sql=real_tl_sql,
            params={"entity_id": target_entity_id},
        )
    )
    return results


async def _cleanup(session: AsyncSession) -> None:
    await session.execute(
        text(
            "TRUNCATE TABLE event_entity_links, dlq_events, market_events, "
            "raw_ingest_queue, entity_alias, us_kr_group_map, entity_master "
            "RESTART IDENTITY CASCADE"
        )
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="PostgreSQL EXPLAIN ANALYZE benchmark runner")
    parser.add_argument("--events", type=int, default=60000)
    parser.add_argument("--queue-rows", type=int, default=30000)
    parser.add_argument("--dlq-rows", type=int, default=5000)
    parser.add_argument("--offset-depth", type=int, default=40000)
    parser.add_argument("--seed-only", action="store_true")
    parser.add_argument("--cleanup", action="store_true")
    parser.add_argument("--markdown", action="store_true")
    return parser


async def _main_async(args: argparse.Namespace) -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    try:
        async with factory() as session, session.begin():
            target_entity_id = await seed_synthetic_dataset(
                session,
                events=args.events,
                queue_rows=args.queue_rows,
                dlq_rows=args.dlq_rows,
            )

        if args.seed_only:
            print(
                f"Seeded {args.events} events, {args.queue_rows} queue rows, "
                f"{args.dlq_rows} DLQ rows."
            )
            return

        async with factory() as session, session.begin():
            depth = min(args.offset_depth, max(0, (args.events // 2) - 10))
            results = await run_benchmarks(
                session,
                target_entity_id=target_entity_id,
                offset_depth=depth,
            )

        if args.markdown:
            print(
                render_markdown_report(
                    results,
                    events=args.events,
                    queue_rows=args.queue_rows,
                    dlq_rows=args.dlq_rows,
                )
            )
        else:
            for res in results:
                print(
                    f"[{res.name}] {res.variant}: exec={res.execution_ms:.3f}ms "
                    f"plan={res.planning_ms:.3f}ms ({res.primary_scan})"
                )

        if args.cleanup:
            async with factory() as session, session.begin():
                await _cleanup(session)
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(_main_async(build_parser().parse_args()))


if __name__ == "__main__":
    main()
