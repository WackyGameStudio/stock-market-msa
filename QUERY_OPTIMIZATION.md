# PostgreSQL Query Optimization Report

This document summarizes the indexing and pagination optimizations applied in `stock-market-msa` and records real `EXPLAIN (ANALYZE, BUFFERS)` measurements on PostgreSQL 16.

## Reproducing Locally

```bash
uv run python -m benchmarks.run_explain_benchmark \
  --events 60000 --queue-rows 30000 --dlq-rows 5000 --offset-depth 40000 --cleanup --markdown
```

## Optimization Design Summary

1. **Keyset Cursor Pagination + `is_cluster_primary` Partial Index**
   - Avoids deep `OFFSET` scans and avoids `DISTINCT ON` breakage on cursor pagination.
   - API filter uses literal `is_cluster_primary = true` (not `IS TRUE`) so PostgreSQL matches the partial index predicate.
   - Index:
     ```sql
     CREATE INDEX ix_market_events_primary_published_id_desc
       ON market_events (published_at DESC, id DESC)
       WHERE is_cluster_primary = TRUE;
     ```
2. **Stock Timeline Join Without Extra Sort**
   - Denormalizes `published_at` onto `event_entity_links` so backfilled/delayed events remain correctly ordered without sorting after join.
   - `/v1/stocks/{code}/timeline` uses a 2-leg indexed Top-N merge (removing `OR` + `DISTINCT` + `Incremental Sort`).
   - Index:
     ```sql
     CREATE INDEX ix_event_entity_links_entity_published_event_desc
       ON event_entity_links (entity_id, published_at DESC, event_id DESC);
     ```
3. **`pg_trgm` GIN Index for Substring Search**
   - Enables fast `ILIKE '%keyword%'` lookups on `market_events.title` and `entity_alias.alias_text`.
   - Indexes:
     ```sql
     CREATE INDEX ix_market_events_title_trgm ON market_events USING gin (title gin_trgm_ops);
     CREATE INDEX ix_entity_alias_alias_text_trgm ON entity_alias USING gin (alias_text gin_trgm_ops);
     ```
4. **Partial Indexes for Queue & DLQ Operational Paths**
   - Keeps `FOR UPDATE SKIP LOCKED` queue consumption and unprocessed DLQ monitoring fast even as historical rows accumulate.
   - Indexes:
     ```sql
     CREATE INDEX ix_raw_ingest_queue_pending
       ON raw_ingest_queue (source, available_at, id)
       WHERE status = 'PENDING';
     CREATE INDEX ix_dlq_events_unprocessed_created_desc
       ON dlq_events (created_at DESC)
       WHERE reprocessed_at IS NULL;
     ```

## Measured Results (PostgreSQL 16 — CI `ubuntu-latest`)

Captured verbatim from GitHub Actions run [`51492878809`](https://github.com/WackyGameStudio/stock-market-msa/actions/runs/51492878809/job/159132743982) (`postgres:16-alpine`, PR #10).

### Synthetic Dataset: 60,000 events | 30,000 queue | 5,000 DLQ

| Benchmark | Variant | Scan Type | Planning (ms) | Execution (ms) | Speedup / Note |
|---|---|---|---:|---:|---|
| 1. Pagination | `OFFSET 29990` | `Index Scan` | 0.045 | 5.038 | 1,352 shared hits (30,020 rows scanned) |
| 1. Pagination | **Keyset Cursor (partial idx)** | `Index Scan` | 0.071 | **0.042** | **120.0× faster** (4 shared hits) |
| 2. Stock Timeline | No Index (`Seq Scan`) | `Seq Scan` | 0.670 | 13.515 | 2,205 shared hits + Hash Join + Sort |
| 2. Stock Timeline | **Composite DESC Index** | `Index Only Scan -> Index Scan` | 0.383 | **0.164** | **82.4× faster** (106 shared hits, no Sort) |
| 3. Title Search | No Index (`Seq Scan`) | `Seq Scan` | 0.188 | 1.012 | Stops after 1,470 rows (`LIMIT 30`) |
| 3. Title Search | `pg_trgm` GIN Index | `Seq Scan` | 0.146 | 0.977 | Planner rationally picks `Seq Scan` (see note below) |
| 4a. Queue `PENDING` | No Index (`Seq Scan`) | `Seq Scan` | 0.463 | 2.871 | 29,850 rows filtered out (518 shared hits) |
| 4a. Queue `PENDING` | **Partial Index** | `Bitmap Heap Scan -> Bitmap Index Scan` | 0.066 | **0.238** | **12.1× faster** (151 shared hits) |
| 4b. DLQ Unprocessed | No Index (`Seq Scan`) | `Seq Scan` | 0.269 | 0.518 | 4,900 rows filtered out (77 shared hits) |
| 4b. DLQ Unprocessed | **Partial Index** | `Index Scan` | 0.032 | **0.054** | **9.6× faster** (16 shared hits, no Sort) |
| 5. Real API `/v1/events/live` | **`= true` (partial idx)** | `Index Scan` | 0.067 | **0.040** | **5 shared hits** (no Filter, no Sort) |
| 6. Real API `/v1/stocks/{code}/timeline` | **Leg 1 `Index Only Scan`** | `Index Only Scan` | 0.039 | **0.051** | **16 shared hits** (no DISTINCT, no `Incremental Sort`) |

> **OFFSET / Keyset Result Equivalence**: `benchmarks/run_explain_benchmark.py` asserts `offset_ids == keyset_ids` on every run to guarantee exact page boundary equivalence.
>
> **Planner Observation on Benchmark 3 (`pg_trgm` GIN)**:
> For an unordered `ILIKE '%반도체%' LIMIT 30` query where ~2% of uniformly distributed rows match (1,200 rows), PostgreSQL's cost-based planner rationally chooses `Seq Scan` because it collects 30 rows after examining only 1,500 rows (42 buffer hits, ~0.98 ms). The `pg_trgm` GIN index becomes decisive on rare keywords, `COUNT(*)` aggregations, and `entity_alias` lookups where early-stop `Seq Scan` would have to traverse the entire table.

#### 1. Pagination — `OFFSET 29990`
```text
Limit  (cost=3747.20..3750.95 rows=30 width=73) (actual time=4.996..5.022 rows=30 loops=1)
  Buffers: shared hit=1352
  ->  Index Scan using ix_market_events_primary_published_id_desc on market_events  (cost=0.29..5625.03 rows=45020 width=73) (actual time=0.020..3.981 rows=30020 loops=1)
        Buffers: shared hit=1352
Planning:
  Buffers: shared hit=1
Planning Time: 0.045 ms
Execution Time: 5.038 ms
```

#### 1. Pagination — Keyset Cursor (partial idx)
```text
Limit  (cost=0.29..8.07 rows=30 width=73) (actual time=0.017..0.023 rows=30 loops=1)
  Buffers: shared hit=4
  ->  Index Scan using ix_market_events_primary_published_id_desc on market_events  (cost=0.29..3910.99 rows=15083 width=73) (actual time=0.016..0.021 rows=30 loops=1)
        Index Cond: (ROW(published_at, id) < ROW('2026-12-04 11:23:30+00'::timestamp with time zone, '20014'::bigint))
        Buffers: shared hit=4
Planning:
  Buffers: shared hit=1
Planning Time: 0.071 ms
Execution Time: 0.042 ms
```

#### 2. Stock Timeline — No Index (`Seq Scan`)
```text
Limit  (cost=3762.28..3762.35 rows=30 width=81) (actual time=13.445..13.451 rows=30 loops=1)
  Buffers: shared hit=2205
  ->  Sort  (cost=3762.28..3765.24 rows=1184 width=81) (actual time=13.444..13.448 rows=30 loops=1)
        Sort Key: l.published_at DESC, m.id DESC
        Sort Method: top-N heapsort  Memory: 33kB
        Buffers: shared hit=2205
        ->  Hash Join  (cost=1264.80..3727.31 rows=1184 width=81) (actual time=3.675..13.152 rows=1200 loops=1)
              Hash Cond: (m.id = l.event_id)
              Buffers: shared hit=2205
              ->  Seq Scan on market_events m  (cost=0.00..2305.00 rows=60000 width=65) (actual time=0.005..5.046 rows=60000 loops=1)
                    Buffers: shared hit=1705
              ->  Hash  (cost=1250.00..1250.00 rows=1184 width=16) (actual time=3.659..3.660 rows=1200 loops=1)
                    Buckets: 2048  Batches: 1  Memory Usage: 73kB
                    Buffers: shared hit=500
                    ->  Seq Scan on event_entity_links l  (cost=0.00..1250.00 rows=1184 width=16) (actual time=0.006..3.495 rows=1200 loops=1)
                          Filter: (entity_id = '1'::bigint)
                          Rows Removed by Filter: 58800
                          Buffers: shared hit=500
Planning:
  Buffers: shared hit=83
Planning Time: 0.670 ms
Execution Time: 13.515 ms
```

#### 2. Stock Timeline — Composite DESC Index
```text
Limit  (cost=0.70..168.04 rows=30 width=81) (actual time=0.047..0.113 rows=30 loops=1)
  Buffers: shared hit=106
  ->  Nested Loop  (cost=0.70..6604.83 rows=1184 width=81) (actual time=0.046..0.110 rows=30 loops=1)
        Buffers: shared hit=106
        ->  Index Only Scan using ix_event_entity_links_entity_published_event_desc on event_entity_links l  (cost=0.41..2060.75 rows=1184 width=16) (actual time=0.035..0.049 rows=30 loops=1)
              Index Cond: (entity_id = '1'::bigint)
              Heap Fetches: 30
              Buffers: shared hit=16
        ->  Index Scan using pk_market_events on market_events m  (cost=0.29..3.84 rows=1 width=65) (actual time=0.002..0.002 rows=1 loops=30)
              Index Cond: (id = l.event_id)
              Buffers: shared hit=90
Planning:
  Buffers: shared hit=25
Planning Time: 0.383 ms
Execution Time: 0.164 ms
```

#### 3. Title Search — No Index (`Seq Scan`)
```text
Limit  (cost=0.00..60.77 rows=30 width=65) (actual time=0.039..1.004 rows=30 loops=1)
  Buffers: shared hit=42
  ->  Seq Scan on market_events  (cost=0.00..2455.00 rows=1212 width=65) (actual time=0.038..1.001 rows=30 loops=1)
        Filter: (title ~~* '%반도체%'::text)
        Rows Removed by Filter: 1470
        Buffers: shared hit=42
Planning:
  Buffers: shared hit=8
Planning Time: 0.188 ms
Execution Time: 1.012 ms
```

#### 3. Title Search — `pg_trgm` GIN Index
```text
Limit  (cost=0.00..60.77 rows=30 width=65) (actual time=0.038..0.970 rows=30 loops=1)
  Buffers: shared hit=42
  ->  Seq Scan on market_events  (cost=0.00..2455.00 rows=1212 width=65) (actual time=0.037..0.967 rows=30 loops=1)
        Filter: (title ~~* '%반도체%'::text)
        Rows Removed by Filter: 1470
        Buffers: shared hit=42
Planning:
  Buffers: shared hit=2
Planning Time: 0.146 ms
Execution Time: 0.977 ms
```

#### 4a. Queue `PENDING` — No Index (`Seq Scan`)
```text
Limit  (cost=896.99..897.04 rows=20 width=22) (actual time=2.849..2.852 rows=20 loops=1)
  Buffers: shared hit=518
  ->  Sort  (cost=896.99..897.37 rows=150 width=22) (actual time=2.848..2.849 rows=20 loops=1)
        Sort Key: available_at, id
        Sort Method: top-N heapsort  Memory: 26kB
        Buffers: shared hit=518
        ->  Seq Scan on raw_ingest_queue  (cost=0.00..893.00 rows=150 width=22) (actual time=0.027..2.812 rows=150 loops=1)
              Filter: ((status)::text = 'PENDING'::text)
              Rows Removed by Filter: 29850
              Buffers: shared hit=518
Planning:
  Buffers: shared hit=55 read=1
Planning Time: 0.463 ms
Execution Time: 2.871 ms
```

#### 4a. Queue `PENDING` — Partial Index
```text
Limit  (cost=342.90..342.95 rows=20 width=22) (actual time=0.199..0.202 rows=20 loops=1)
  Buffers: shared hit=151
  ->  Sort  (cost=342.90..343.27 rows=150 width=22) (actual time=0.199..0.200 rows=20 loops=1)
        Sort Key: available_at, id
        Sort Method: top-N heapsort  Memory: 26kB
        Buffers: shared hit=151
        ->  Bitmap Heap Scan on raw_ingest_queue  (cost=8.93..338.91 rows=150 width=22) (actual time=0.030..0.170 rows=150 loops=1)
              Recheck Cond: ((status)::text = 'PENDING'::text)
              Heap Blocks: exact=150
              Buffers: shared hit=151
              ->  Bitmap Index Scan on ix_raw_ingest_queue_pending  (cost=0.00..8.89 rows=150 width=0) (actual time=0.011..0.011 rows=150 loops=1)
                    Buffers: shared hit=1
Planning:
  Buffers: shared hit=1
Planning Time: 0.066 ms
Execution Time: 0.238 ms
```

#### 4b. DLQ Unprocessed — No Index (`Seq Scan`)
```text
Limit  (cost=129.66..129.71 rows=20 width=24) (actual time=0.499..0.502 rows=20 loops=1)
  Buffers: shared hit=77
  ->  Sort  (cost=129.66..129.91 rows=100 width=24) (actual time=0.499..0.500 rows=20 loops=1)
        Sort Key: created_at DESC
        Sort Method: top-N heapsort  Memory: 27kB
        Buffers: shared hit=77
        ->  Seq Scan on dlq_events  (cost=0.00..127.00 rows=100 width=24) (actual time=0.009..0.472 rows=100 loops=1)
              Filter: (reprocessed_at IS NULL)
              Rows Removed by Filter: 4900
              Buffers: shared hit=77
Planning:
  Buffers: shared hit=34
Planning Time: 0.269 ms
Execution Time: 0.518 ms
```

#### 4b. DLQ Unprocessed — Partial Index
```text
Limit  (cost=0.14..3.04 rows=20 width=24) (actual time=0.033..0.042 rows=20 loops=1)
  Buffers: shared hit=16
  ->  Index Scan using ix_dlq_events_unprocessed_created_desc on dlq_events  (cost=0.14..14.64 rows=100 width=24) (actual time=0.033..0.040 rows=20 loops=1)
        Buffers: shared hit=16
Planning Time: 0.032 ms
Execution Time: 0.054 ms
```

#### 5. Real API `/v1/events/live` — `= true` (partial idx)
```text
Limit  (cost=0.29..4.04 rows=30 width=73) (actual time=0.017..0.025 rows=30 loops=1)
  Buffers: shared hit=5
  ->  Index Scan using ix_market_events_primary_published_id_desc on market_events  (cost=0.29..5625.03 rows=45020 width=73) (actual time=0.017..0.023 rows=30 loops=1)
        Buffers: shared hit=5
Planning:
  Buffers: shared hit=1
Planning Time: 0.067 ms
Execution Time: 0.040 ms
```

#### 6. Real API `/v1/stocks/{code}/timeline` — Leg 1 `Index Only Scan`
```text
Limit  (cost=0.41..52.62 rows=30 width=16) (actual time=0.018..0.031 rows=30 loops=1)
  Buffers: shared hit=16
  ->  Index Only Scan using ix_event_entity_links_entity_published_event_desc on event_entity_links  (cost=0.41..2060.75 rows=1184 width=16) (actual time=0.017..0.028 rows=30 loops=1)
        Index Cond: (entity_id = '1'::bigint)
        Heap Fetches: 30
        Buffers: shared hit=16
Planning Time: 0.039 ms
Execution Time: 0.051 ms
```
