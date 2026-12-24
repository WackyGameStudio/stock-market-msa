# stock-market-msa

Event-driven market intelligence microservice platform that collects, normalizes, deduplicates, links, and serves unstructured equity market events (**OpenDART disclosures**, **official Korean finance RSS feeds**, **US market news & ETF macro proxies**, and **SEC EDGAR 8-K / Form 4 filings**) as AI-ready REST and SSE APIs.

## Architecture

The platform enforces strict separation between **data infrastructure (`core/`)** and **API-only consumers (`consumers/`)** across **3 isolated Docker networks** (`8` containers total):

```text
[External Sources]
  OpenDART  |  KR Finance RSS (6 feeds)  |  Finnhub / US RSS  |  SEC EDGAR (16 tickers)
        |
        v  egress-net (outbound bridge: collectors & batch-worker only)
+------------------------ db-net (internal: true, no internet) ------------------------+
|  collector-dart      collector-kr-news     batch-worker (supercronic)                |
|        \                    |                    /                                   |
|         +--------> postgres:16-alpine <---------+                                    |
|                    (raw_ingest_queue -> market_events, 9 tables, pg_trgm)            |
|                             ^                                                        |
|  processor-enricher --------+  FOR UPDATE SKIP LOCKED + SAVEPOINT + DLQ + NOTIFY     |
|  core-api (FastAPI) --------+  REST (Keyset Cursor) + SSE (LISTEN/NOTIFY + replay)   |
+------------------------------------+-------------------------------------------------+
                                     | HTTP / SSE only
+------------------------------------v---- edge-net (isolated from postgres) ----------+
|  consumer-web (nginx:alpine)           consumer-bot (lightweight httpx)              |
|  - /v1/* reverse proxy (SSE-ready)     - 07:30 KST premarket briefing dispatch       |
|  - Briefing tab & Live SSE tab         - Important DART SSE alerts (TG/Discord)      |
+--------------------------------------------------------------------------------------+
```

### Container & Resource Budget (Single-Node Friendly)

| Service | Networks | Port Binding | Memory Limit | Purpose |
|---|---|---|---:|---|
| `postgres` | `db-net` | `127.0.0.1:55433:5432` | `512m` | Dedicated PostgreSQL 16 + `pg_trgm` |
| `collector-dart` | `db-net`, `egress-net` | — | `128m` | OpenDART paginated disclosure poller |
| `collector-kr-news` | `db-net`, `egress-net` | — | `128m` | 6 official Korean finance RSS feeds (fault-isolated) |
| `batch-worker` | `db-net`, `egress-net` | — | `256m` | `supercronic` KST schedule + `--trade-date` CLI |
| `processor-enricher` | `db-net` | — | `256m` | 2-stage normalizer/enricher (`PROCESSOR_SOURCES=ALL`) |
| `core-api` | `db-net`, `edge-net` | `${TAILSCALE_BIND_IP:-127.0.0.1}:8000:8000` | `256m` | FastAPI REST (6 endpoints) + SSE |
| `consumer-web` | `edge-net` | `${TAILSCALE_BIND_IP:-127.0.0.1}:8080:80` | `64m` | Static UI + Nginx `/v1/*` proxy (`--profile consumers`) |
| `consumer-bot` | `edge-net` | — | `96m` | Telegram / Discord / Console notifier (`--profile consumers`) |

## Key Engineering Decisions

- **PostgreSQL Queue (`FOR UPDATE SKIP LOCKED`) instead of Kafka**: Decouples ingestion from enrichment with single-transaction crash rollback, `lease_until` recovery, replayability, `dlq_events` isolation, and `pg_notify` SSE fanout—while keeping a clean boundary to swap in Kafka at higher throughput.
- **`supercronic` + `batch_job_runs` instead of Airflow**: Lightweight idempotent scheduling with `--trade-date YYYY-MM-DD` backfill CLI, partial unique index blocking duplicate `RUNNING` jobs, and automatic 30-day pruning of processed queue rows.
- **Official Multi-RSS instead of Keyword Search APIs**: Avoids API terms restrictions around long-term DB storage and AI processing; stores metadata, short snippets (≤300 chars), canonical URLs, and `provenance_json` only.
- **Horizontal Processor Split (`PROCESSOR_SOURCES`)**: Run unified (`ALL`) on small hosts or split containers (`dart,kr_news` vs `us_news,sec_edgar`) with zero code changes.

## Database Schema (16 Tables)

Core pipeline (`001`–`002`): `entity_master`, `entity_alias`, `us_kr_group_map`, `raw_ingest_queue`, `market_events`, `event_entity_links`, `premarket_briefings`, `premarket_briefing_snapshots`, `batch_job_runs`, `source_poll_status`, `dlq_events`.

Structured filings & multi-consumer hub (`002`–`005`): `insider_transactions` (SEC Form 4/4A), `institutional_holdings` (SEC 13F-HR/A), `watchlists`, `watchlist_items`, `research_reports`, plus `entity_master.cusip` for DB-driven 13F resolution.

## Core API Endpoints

| Method & Path | Description |
|---|---|
| `GET /v1/briefings/premarket/{trade_date}` | Reproducible premarket briefing snapshot (`?version=N`, business-day window) |
| `GET /v1/events/live` | Live/recent events with **Keyset Cursor** pagination (`= true` partial index) |
| `GET /v1/events/stream` | Commit-ordered SSE (`publish_seq`, paginated replay, `resync_required`) |
| `GET /v1/stocks/{code}/timeline` | Unified KR/US timeline (2-leg indexed merge) |
| `GET /v1/stocks/{code}/insiders` | SEC Form 4/4A reconstructed insider transactions (`as_of`, Decimal, XML XPath) |
| `GET /v1/stocks/{code}/institutions` | SEC 13F-HR/A institutional holdings & QoQ comparison guards |
| `GET /v1/reports/stocks/{code}/dossier` | Single-call stock research packet for report apps, AI agents, and bots |
| `GET/POST /v1/reports`, `GET /v1/reports/{id}` | Persistent shared research reports store |
| `GET/POST /v1/watchlists`, `POST/DELETE .../items` | Central watchlists shared across consumers |
| `GET /v1/entities/resolve?q=...` | Unified entity lookup across codes, names, and `pg_trgm` aliases |
| `GET /v1/health/pipeline`, `GET /metrics` | Liveness vs data-quality status, source poll health, Prometheus metrics |
| `GET /v1/ops/dlq`, `POST /v1/ops/dlq/{id}/reprocess` | DLQ inspection and token-gated reprocessing |

## Consumers & Optional Profiles

- **`consumer-web`** (`--profile consumers`, `:8080`): 4-tab control tower (Briefing, Live SSE + Provenance, Unified Stock Timeline + Form 4/13F, Ops/DLQ)
- **`consumer-bot`** (`--profile consumers`): Multi-event alert notifier (`DART_FILING,SEC_8K,SEC_FORM4`) with watchlist-based routing/cooldowns, persistent checkpoint volume, and Telegram on-demand commands (`/brief`, `/stock`, `/insiders`, `/watchlist`, `/health`)
- **`consumer-mcp`** (`--profile mcp`, `:8090`): Zero-DB MCP server (`stdio` or `http` transport, 8 tools, AI-Ready Envelope)
- **`redis`** (`--profile redis`), **`redpanda`** (`--profile kafka`): Optional scale-out adapters (`core/api/cache.py`, `core/shared/broker_kafka.py`)

## Query Performance Benchmarks

Full `EXPLAIN (ANALYZE, BUFFERS)` execution plans on **60,000 events / 30,000 queue rows / 5,000 DLQ rows** are documented in [QUERY_OPTIMIZATION.md](./QUERY_OPTIMIZATION.md).

| Benchmark (PostgreSQL 16, CI `ubuntu-latest`) | Baseline | Optimized | Speedup |
|---|---:|---:|---:|
| Deep Pagination (`OFFSET 29990` vs Keyset partial idx) | 5.038 ms (`1,352` hits) | **0.042 ms** (`4` hits) | **120.0×** |
| Stock Timeline Join (`Seq Scan` vs composite DESC idx) | 13.515 ms (`2,205` hits) | **0.164 ms** (`106` hits) | **82.4×** |
| Queue `PENDING` Scan (`Seq Scan` vs partial idx) | 2.871 ms (`518` hits) | **0.238 ms** (`151` hits) | **12.1×** |
| DLQ Unprocessed Scan (`Seq Scan` vs partial idx) | 0.518 ms (`77` hits) | **0.054 ms** (`16` hits) | **9.6×** |
| Real API `/v1/events/live (= true)` | — | **0.040 ms** (`5` hits) | partial idx |
| Real API `/v1/stocks/{code}/timeline` (Leg 1) | — | **0.051 ms** (`16` hits) | `Index Only Scan` |

## CI/CD & Security

- **CI (`.github/workflows/ci.yml`)**: Runs on every PR and `main` push using GitHub-hosted `ubuntu-latest` + `postgres:16-alpine` (Ruff lint/format, Alembic `upgrade → downgrade → upgrade`, unit/contract/live Postgres integration tests, 60k-row `EXPLAIN ANALYZE` benchmark, Compose validation, and 4 Docker image builds).
- **CD (`.github/workflows/deploy.yml`)**: Triggered on `main` push / `workflow_dispatch` only (**never on PRs**). Publishes lowercase images to GHCR (`ghcr.io/wackygamestudio/stock-market-msa-*`) and optionally deploys via Tailscale Ephemeral OAuth + SSH with healthcheck gate and automatic `PREV_TAG` rollback.
- **No self-hosted runners on PRs**, no committed secrets, and loopback/`TAILSCALE_BIND_IP` host port bindings.

## Quickstart

```bash
# Local dev & verification
cp .env.example .env
uv sync --dev --python 3.12
uv run ruff check .
uv run pytest -v tests/unit tests/contract

# Full Docker Compose stack (core + web-monitor + alert-bot)
docker compose up -d postgres --wait
docker compose run --rm --no-deps core-api alembic upgrade head
docker compose --profile consumers up -d

# Idempotent batch CLI backfill
docker compose exec batch-worker python -m core.batch.cli sync_master --trade-date 2026-12-24
docker compose exec batch-worker python -m core.batch.cli build_briefing --trade-date 2026-12-24

# Replay previously collected events for off-hours SSE demos
python -m scripts.replay_demo --limit 10 --interval 1.5

# Export a flat taxonomy JSON for N100 read-only volume mount
python -m scripts.export_bt2_taxonomy --input /path/to/stock_groups.json --output /tmp/stock_groups.json
```
