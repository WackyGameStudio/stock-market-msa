# stock-market-msa

Event-driven market intelligence microservice platform that collects, normalizes, deduplicates, and serves unstructured equity market events (OpenDART filings, Korean financial RSS feeds, US market news/macro proxies, and SEC EDGAR 8-K / Form 4 filings) as AI-ready REST and SSE APIs.

## Architecture Overview

The system separates **data infrastructure (`core/`)** from **API-only consumers (`consumers/`)** across three isolated Docker networks:

- **`db-net` (`internal: true`)**: PostgreSQL 16 + collectors + batch worker + processor + `core-api` (no direct internet access, no consumer access)
- **`egress-net` (outbound bridge)**: `collector-dart`, `collector-kr-news`, `batch-worker` only
- **`edge-net`**: `core-api`, `consumer-web` (Nginx reverse proxy for `/v1/*`), `consumer-bot` (strictly isolated from PostgreSQL)

### Two-Stage Pipeline (PostgreSQL Queue + DLQ)

1. **Ingest**: Collectors and batch jobs append raw JSON payloads into `raw_ingest_queue` with `UNIQUE(source, source_event_id)` idempotency and a `trace_id`.
2. **Process & Enrich**: `processor-enricher` consumes rows inside a single transaction via `SELECT ... FOR UPDATE SKIP LOCKED` (automatic rollback on crash/OOM, plus `lease_until` support if split), runs plugin normalizers (`PROCESSOR_SOURCES=ALL` or split per source), resolves entities/aliases, links DART corrections, clusters duplicates (`is_cluster_primary`), isolates failures to `dlq_events`, and emits PostgreSQL `NOTIFY market_events_ch` for low-latency SSE streaming.

## Tech Stack

- **Language & Runtime**: Python 3.12, `uv`
- **API**: FastAPI, Pydantic v2, SSE (`LISTEN/NOTIFY` + `Last-Event-ID` DB replay)
- **Database**: PostgreSQL 16 (`pg_trgm`), SQLAlchemy 2.0 Async, Alembic
- **Scheduling**: `supercronic` + `batch_job_runs` metadata + idempotent `--trade-date` CLI
- **Packaging & CI**: Multi-stage Docker Compose (8 containers, 3 networks, profiles), GitHub Actions (Ruff, Alembic roundtrip, real Postgres 16 integration tests, Docker image builds)

## Repository Layout

```text
core/
  shared/        # Settings, JSON structured logging, async DB, 9 ORM models
  collectors/    # OpenDART and official Korean finance RSS collectors
  batch/         # supercronic schedules and --trade-date idempotent CLI
  processor/     # Normalizer bridge plugins and SKIP LOCKED worker
  api/           # FastAPI REST + SSE service
consumers/
  web-monitor/   # nginx:alpine static UI + /v1/* reverse proxy (SSE-ready)
  alert-bot/     # Lightweight httpx alert consumer (Telegram/Discord/Console)
alembic/         # Async migrations (001_initial_schema)
seeds/           # Public sample entity groups and US->KR theme mappings
tests/           # Unit and PostgreSQL 16 integration tests
```

## Quickstart (Local Development)

```bash
cp .env.example .env
# Fill in OPENDART_API_KEY, FINNHUB_API_KEY, SEC_EDGAR_USER_AGENT, and POSTGRES_PASSWORD
uv sync --dev --python 3.12
uv run ruff check .
uv run pytest -v tests/unit
```

With Docker installed:

```bash
# Core stack only
docker compose up -d

# Run database migrations
docker compose run --rm --no-deps core-api alembic upgrade head

# Include API-only consumers (web-monitor + alert-bot)
docker compose --profile consumers up -d
```

## Security Notes

- Never commit `.env`, API keys, tokens, private IPs, or personal taxonomy files.
- Host ports bind to `${TAILSCALE_BIND_IP:-127.0.0.1}` by default to avoid unintended `0.0.0.0` exposure.
- Only metadata, short snippets, canonical links, and provenance records are stored; full article text is not redistributed.
