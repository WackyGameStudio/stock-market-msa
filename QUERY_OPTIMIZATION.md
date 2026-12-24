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
   - Index:
     ```sql
     CREATE INDEX ix_market_events_primary_published_id_desc
       ON market_events (published_at DESC, id DESC)
       WHERE is_cluster_primary = TRUE;
     ```
2. **Stock Timeline Join Without Extra Sort**
   - Denormalizes `published_at` onto `event_entity_links` so backfilled/delayed events remain correctly ordered without sorting after join.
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

Captured verbatim from GitHub Actions run [`51113270800`](https://github.com/WackyGameStudio/stock-market-msa/actions/runs/51113270800/job/157839013791) (`postgres:16-alpine`).

### Synthetic Dataset: 60,000 events | 30,000 queue | 5,000 DLQ

| Benchmark | Variant | Scan Type | Planning (ms) | Execution (ms) | Speedup / Note |
|---|---|---|---:|---:|---|
| 1. Pagination | `OFFSET 29990` | `Index Scan` | 0.096 | 6.090 | 1,352 shared hits (30,020 rows scanned) |
| 1. Pagination | **Keyset Cursor (partial idx)** | `Index Scan` | 0.110 | **0.092** | **66.2× faster** (4 shared hits) |
| 2. Stock Timeline | No Index (`Seq Scan`) | `Seq Scan` | 0.839 | 14.461 | 2,205 shared hits + Hash Join + Sort |
| 2. Stock Timeline | **Composite DESC Index** | `Index Only Scan -> Index Scan` | 0.366 | **0.120** | **120.5× faster** (106 shared hits, no Sort) |
| 3. Title Search | No Index (`Seq Scan`) | `Seq Scan` | 0.178 | 1.020 | Stops after 1,470 rows (`LIMIT 30`) |
| 3. Title Search | `pg_trgm` GIN Index | `Seq Scan` | 0.116 | 0.990 | Planner rationally picks `Seq Scan` (see note below) |
| 4a. Queue `PENDING` | No Index (`Seq Scan`) | `Seq Scan` | 0.626 | 2.770 | 29,850 rows filtered out (518 shared hits) |
| 4a. Queue `PENDING` | **Partial Index** | `Bitmap Heap Scan -> Bitmap Index Scan` | 0.047 | **0.196** | **14.1× faster** (151 shared hits) |
| 4b. DLQ Unprocessed | No Index (`Seq Scan`) | `Seq Scan` | 0.390 | 0.475 | 4,900 rows filtered out (77 shared hits) |
| 4b. DLQ Unprocessed | **Partial Index** | `Index Scan` | 0.030 | **0.040** | **11.9× faster** (16 shared hits, no Sort) |

> **Planner Observation on Benchmark 3 (`pg_trgm` GIN)**:
> For an unordered `ILIKE '%반도체%' LIMIT 30` query where ~2% of uniformly distributed rows match (1,200 rows), PostgreSQL's cost-based planner rationally chooses `Seq Scan` because it collects 30 rows after examining only 1,500 rows (42 buffer hits, ~0.99 ms). The `pg_trgm` GIN index becomes decisive on rare keywords, `COUNT(*)` aggregations, and `entity_alias` lookups where early-stop `Seq Scan` would have to traverse the entire table.

#### 1. Pagination — `OFFSET 29990`
```text
Limit  (cost=3749.97..3753.72 rows=30 width=73) (actual time=6.066..6.074 rows=30 loops=1)
  Buffers: shared hit=1352
  ->  Index Scan using ix_market_events_primary_published_id_desc on market_events  (cost=0.29..5623.18 rows=44972 width=73) (actual time=0.015..5.074 rows=30020 loops=1)
        Buffers: shared hit=1352
Planning:
  Buffers: shared hit=5
Planning Time: 0.096 ms
Execution Time: 6.090 ms
```

#### 1. Pagination — Keyset Cursor (partial idx)
```text
Limit  (cost=0.29..8.08 rows=30 width=73) (actual time=0.021..0.028 rows=30 loops=1)
  Buffers: shared hit=4
  ->  Index Scan using ix_market_events_primary_published_id_desc on market_events  (cost=0.29..3909.92 rows=15054 width=73) (actual time=0.020..0.025 rows=30 loops=1)
        Index Cond: (ROW(published_at, id) < ROW('2026-12-04 11:23:15+00'::timestamp with time zone, '20013'::bigint))
        Buffers: shared hit=4
Planning:
  Buffers: shared hit=5
Planning Time: 0.110 ms
Execution Time: 0.092 ms
```

#### 2. Stock Timeline — No Index (`Seq Scan`)
```text
Limit  (cost=3764.80..3764.88 rows=30 width=81) (actual time=14.407..14.411 rows=30 loops=1)
  Buffers: shared hit=2205
  ->  Sort  (cost=3764.80..3767.91 rows=1244 width=81) (actual time=14.406..14.408 rows=30 loops=1)
        Sort Key: l.published_at DESC, m.id DESC
        Sort Method: top-N heapsort  Memory: 33kB
        Buffers: shared hit=2205
        ->  Hash Join  (cost=1265.55..3728.06 rows=1244 width=81) (actual time=4.116..14.104 rows=1200 loops=1)
              Hash Cond: (m.id = l.event_id)
              Buffers: shared hit=2205
              ->  Seq Scan on market_events m  (cost=0.00..2305.00 rows=60000 width=65) (actual time=0.004..5.035 rows=60000 loops=1)
                    Buffers: shared hit=1705
              ->  Hash  (cost=1250.00..1250.00 rows=1244 width=16) (actual time=4.098..4.098 rows=1200 loops=1)
                    Buckets: 2048  Batches: 1  Memory Usage: 73kB
                    Buffers: shared hit=500
                    ->  Seq Scan on event_entity_links l  (cost=0.00..1250.00 rows=1244 width=16) (actual time=0.006..3.912 rows=1200 loops=1)
                          Filter: (entity_id = '1'::bigint)
                          Rows Removed by Filter: 58800
                          Buffers: shared hit=500
Planning:
  Buffers: shared hit=86
Planning Time: 0.839 ms
Execution Time: 14.461 ms
```

#### 2. Stock Timeline — Composite DESC Index
```text
Limit  (cost=0.70..163.71 rows=30 width=81) (actual time=0.031..0.090 rows=30 loops=1)
  Buffers: shared hit=106
  ->  Nested Loop  (cost=0.70..6759.83 rows=1244 width=81) (actual time=0.031..0.087 rows=30 loops=1)
        Buffers: shared hit=106
        ->  Index Only Scan using ix_event_entity_links_entity_published_event_desc on event_entity_links l  (cost=0.41..2065.30 rows=1244 width=16) (actual time=0.019..0.033 rows=30 loops=1)
              Index Cond: (entity_id = '1'::bigint)
              Heap Fetches: 30
              Buffers: shared hit=16
        ->  Index Scan using pk_market_events on market_events m  (cost=0.29..3.77 rows=1 width=65) (actual time=0.001..0.001 rows=1 loops=30)
              Index Cond: (id = l.event_id)
              Buffers: shared hit=90
Planning:
  Buffers: shared hit=24
Planning Time: 0.366 ms
Execution Time: 0.120 ms
```

#### 3. Title Search — No Index (`Seq Scan`)
```text
Limit  (cost=0.00..121.53 rows=30 width=65) (actual time=0.038..1.013 rows=30 loops=1)
  Buffers: shared hit=42
  ->  Seq Scan on market_events  (cost=0.00..2455.00 rows=606 width=65) (actual time=0.038..1.010 rows=30 loops=1)
        Filter: (title ~~* '%반도체%'::text)
        Rows Removed by Filter: 1470
        Buffers: shared hit=42
Planning:
  Buffers: shared hit=7
Planning Time: 0.178 ms
Execution Time: 1.020 ms
```

#### 3. Title Search — `pg_trgm` GIN Index
```text
Limit  (cost=0.00..121.53 rows=30 width=65) (actual time=0.037..0.982 rows=30 loops=1)
  Buffers: shared hit=42
  ->  Seq Scan on market_events  (cost=0.00..2455.00 rows=606 width=65) (actual time=0.037..0.979 rows=30 loops=1)
        Filter: (title ~~* '%반도체%'::text)
        Rows Removed by Filter: 1470
        Buffers: shared hit=42
Planning:
  Buffers: shared hit=1
Planning Time: 0.116 ms
Execution Time: 0.990 ms
```

#### 4a. Queue `PENDING` — No Index (`Seq Scan`)
```text
Limit  (cost=896.99..897.04 rows=20 width=22) (actual time=2.749..2.751 rows=20 loops=1)
  Buffers: shared hit=518
  ->  Sort  (cost=896.99..897.37 rows=150 width=22) (actual time=2.748..2.749 rows=20 loops=1)
        Sort Key: available_at, id
        Sort Method: top-N heapsort  Memory: 26kB
        Buffers: shared hit=518
        ->  Seq Scan on raw_ingest_queue  (cost=0.00..893.00 rows=150 width=22) (actual time=0.023..2.710 rows=150 loops=1)
              Filter: ((status)::text = 'PENDING'::text)
              Rows Removed by Filter: 29850
              Buffers: shared hit=518
Planning:
  Buffers: shared hit=57 read=1
Planning Time: 0.626 ms
Execution Time: 2.770 ms
```

#### 4a. Queue `PENDING` — Partial Index
```text
Limit  (cost=342.90..342.95 rows=20 width=22) (actual time=0.150..0.153 rows=20 loops=1)
  Buffers: shared hit=151
  ->  Sort  (cost=342.90..343.27 rows=150 width=22) (actual time=0.150..0.151 rows=20 loops=1)
        Sort Key: available_at, id
        Sort Method: top-N heapsort  Memory: 26kB
        Buffers: shared hit=151
        ->  Bitmap Heap Scan on raw_ingest_queue  (cost=8.93..338.91 rows=150 width=22) (actual time=0.025..0.118 rows=150 loops=1)
              Recheck Cond: ((status)::text = 'PENDING'::text)
              Heap Blocks: exact=150
              Buffers: shared hit=151
              ->  Bitmap Index Scan on ix_raw_ingest_queue_pending  (cost=0.00..8.89 rows=150 width=0) (actual time=0.008..0.008 rows=150 loops=1)
                    Buffers: shared hit=1
Planning:
  Buffers: shared hit=1
Planning Time: 0.047 ms
Execution Time: 0.196 ms
```

#### 4b. DLQ Unprocessed — No Index (`Seq Scan`)
```text
Limit  (cost=129.66..129.71 rows=20 width=24) (actual time=0.448..0.450 rows=20 loops=1)
  Buffers: shared hit=77
  ->  Sort  (cost=129.66..129.91 rows=100 width=24) (actual time=0.447..0.448 rows=20 loops=1)
        Sort Key: created_at DESC
        Sort Method: top-N heapsort  Memory: 27kB
        Buffers: shared hit=77
        ->  Seq Scan on dlq_events  (cost=0.00..127.00 rows=100 width=24) (actual time=0.009..0.419 rows=100 loops=1)
              Filter: (reprocessed_at IS NULL)
              Rows Removed by Filter: 4900
              Buffers: shared hit=77
Planning:
  Buffers: shared hit=40
Planning Time: 0.390 ms
Execution Time: 0.475 ms
```

#### 4b. DLQ Unprocessed — Partial Index
```text
Limit  (cost=0.14..3.04 rows=20 width=24) (actual time=0.017..0.025 rows=20 loops=1)
  Buffers: shared hit=16
  ->  Index Scan using ix_dlq_events_unprocessed_created_desc on dlq_events  (cost=0.14..14.64 rows=100 width=24) (actual time=0.016..0.023 rows=20 loops=1)
        Buffers: shared hit=16
Planning Time: 0.030 ms
Execution Time: 0.040 ms
```

## Real API Query Verification (PostgreSQL 18 — Local Verification)

After aligning API filters (`is_cluster_primary = true` instead of `IS TRUE`), rewriting `/v1/stocks/{code}/timeline` into a 2-leg indexed Top-N merge (removing `OR` + `DISTINCT` + `Incremental Sort`), and fixing the OFFSET/Keyset benchmark anchor off-by-one (`OFFSET :depth - 1`), the actual API SQL patterns were re-measured on a local temporary PostgreSQL 18 cluster (**20,000 events | 10,000 queue | 2,000 DLQ** — distinct environment from the PG 16 CI baseline above):

| Query | Scan Type | Planning (ms) | Execution (ms) | Buffers |
|---|---|---:|---:|---|
| `5. Real API /v1/events/live (= true)` | `Index Scan using ix_market_events_primary_published_id_desc` | 0.059 | **0.016** | `shared hit=4` (no Filter, no Sort) |
| `6. Real API /v1/stocks/{code}/timeline (Leg 1)` | `Index Only Scan using ix_event_entity_links_entity_published_event_desc` | 0.043 | **0.026** | `shared hit=15` (no DISTINCT, no `Incremental Sort`) |

> **OFFSET / Keyset Result Equivalence**: `benchmarks/run_explain_benchmark.py` now asserts `offset_ids == keyset_ids` on every run to guarantee page boundaries match exactly.
>
> **Note**: CI PostgreSQL 16 numbers should be refreshed on the next GitHub Actions run after pushing these changes.
