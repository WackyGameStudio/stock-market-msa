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

<!-- BENCHMARK_RESULTS_PLACEHOLDER -->
Pending capture from GitHub Actions CI run on PR #5.
