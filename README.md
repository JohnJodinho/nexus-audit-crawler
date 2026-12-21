# Nexus — Distributed Audit Crawler & Query API

[![CI Pipeline](https://github.com/JohnJodinho/nexus-audit-crawler/actions/workflows/ci.yml/badge.svg)](https://github.com/JohnJodinho/nexus-audit-crawler/actions/workflows/ci.yml)
[![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?style=flat&logo=fastapi)](https://fastapi.tiangolo.com)
[![PostgreSQL](https://img.shields.io/badge/Database-Supabase%20Postgres-336791?style=flat&logo=postgresql)](https://supabase.com)
[![Redis](https://img.shields.io/badge/Queue-Upstash%20Redis-DC382D?style=flat&logo=redis)](https://upstash.com)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?style=flat&logo=python)](https://www.python.org)

> **High-throughput, deterministic web crawler and audit analysis engine with dual-tier storage (Supabase PostgreSQL + Appwrite Storage) and FastAPI Query API.**

## Documentation

- [`docs/nexus-architecture.md`](docs/nexus-architecture.md) — architecture, API contracts, worker lifecycle, schema, deployment, operations (start here).
- [`docs/scaling.md`](docs/scaling.md) — measured throughput, limits, how to calculate maximum workers, scaling beyond GitHub Actions.
- Console guide: [`docs/console.md`](https://github.com/JohnJodinho/nexus-audit-console/blob/main/docs/console.md) in `JohnJodinho/nexus-audit-console`.

---

## Architecture Overview

```text
                                  USER / AGENT / CLIENTS
                                            │
                                            │ HTTPS (REST / MCP)
                                            ▼
                    ┌──────────────────────────────────────────────┐
                    │          FastAPI Query REST API              │
                    │   (/api/crawls, /status, /findings, /pages)   │
                    └───────┬──────────────┬──────────────┬────────┘
                            │              │              │
             ┌──────────────┘              │              └──────────────┐
             ▼                             ▼                             ▼
   ┌───────────────────┐         ┌───────────────────┐         ┌───────────────────┐
   │ Supabase Postgres │         │  Upstash Redis    │         │ Appwrite Storage  │
   │ pages / findings  │         │  Task Streams     │         │ Markdown Blobs    │
   └─────────▲─────────┘         └─────────▲─────────┘         └─────────▲─────────┘
             │                             │                             │
             └──────────────────────┐      │      ┌──────────────────────┘
                                    │      │      │
                          ┌─────────┴──────┴──────┴─────────┐
                          │   Distributed Crawler Workers   │
                          │   + Persistence Stream Worker   │
                          └─────────────────────────────────┘
```

---

## Key Features

1. **Deterministic Audit Pipeline (`app/audit/`):**
   - 16 strict boolean audit rules evaluating SEO, Security Headers (CSP, HSTS, X-Frame), Accessibility, and Performance.
   - Closed canvas zones (`head`, `content`, `nav`, `footer`, `server`) and collision-free finding identifiers (`{page_id}:{rule_id}`).
   - Zero LLM calls during crawl time — pure high-speed deterministic evaluation.

2. **Distributed Redis Task Stream & Lua Concurrency (`app/redis_client.py`):**
   - Atomic token bucket per-domain rate limiting via Lua scripts.
   - Pending Entries List (PEL) automatic recovery janitor loop for dead workers.
   - Dead Letter Queue (DLQ) isolation for unreachable or failing targets.

3. **Dual-Tier Durable Persistence (`app/persistence_worker.py`):**
   - Heavy Markdown bodies and screenshots saved as blobs in Appwrite Cloud Storage.
   - Structured metadata, contacts (emails/phones), links, and findings indexed in Supabase PostgreSQL via Async SQLAlchemy.

4. **FastAPI Query API (`app/api/`):**
   - Full REST endpoints for crawl lifecycle management, paginated finding lookups, and rollup summaries.

5. **Model Context Protocol (MCP) Adapter (`app/mcp/`):**
   - Exposes 6 standard MCP agent tools (`start_audit`, `get_audit_status`, `get_audit_summary`, `get_audit_findings`, `get_finding`, `get_page_audit`) for AI agents.

---

## REST API Reference

42 paths in total (39 under `/api`, plus `/`, `/health`, `/ready`). All `/api` routes except `POST /api/auth/login` require a bearer token. `GET /api/crawls/{crawl_id}/events`, `GET /api/events`, and the preview events endpoint are SSE streams (`text/event-stream`), not JSON.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/auth/login` | Operator sign-in; returns `{access_token, token_type: "bearer", expires_in: 3600}` (token valid 60 minutes). Login is rate-limited separately: 10 attempts / 60 s per IP |
| `GET` | `/api/crawls` | List crawls (`domain`, `status`, `limit` 1–100 default 20, `offset`) |
| `POST` | `/api/crawls` | Enqueue a new seed URL and start audit crawl job. New crawl: `201`; a duplicate of an already-active crawl: `200` with `is_duplicate: true` |
| `GET` | `/api/crawls/{id}` | Get top-level crawl configuration and metadata |
| `DELETE` | `/api/crawls/{id}` | Delete the crawl, its database records and Redis state, and Appwrite blobs no surviving crawl or export still references (refcounted purge; blobs shared with a surviving crawl/export are retained) |
| `GET` | `/api/crawls/{id}/status` | Poll runtime progress (`0.0`–`1.0`) and next recommended action (`wait` \| `retrieve` \| `none`) |
| `POST` | `/api/crawls/{id}/pause` | Pause a queued or running crawl |
| `POST` | `/api/crawls/{id}/resume` | Resume a paused crawl |
| `POST` | `/api/crawls/{id}/cancel` | Cancel a non-terminal crawl |
| `POST` | `/api/crawls/{id}/retry-failed` | Requeue tasks from the dead-letter queue (Postgres DLQ rows and the Redis DLQ stream) |
| `POST` | `/api/crawls/{id}/consolidate` | Run final consolidation; returns `current_status: "finished"` (the terminal crawl status is `finished`, not `completed`) |
| `GET` | `/api/crawls/{id}/telemetry` | Dropped-link telemetry (`total_dropped`, `dropped_reasons`, recent events) |
| `GET` | `/api/crawls/{id}/dlq` | Dead-letter queue items (`total_failed_tasks`, `items`) |
| `GET` | `/api/crawls/{id}/graph` | Crawl graph nodes and edges |
| `GET` | `/api/crawls/{id}/export` | Legacy report export, JSON or Markdown (`format=json\|markdown`) |
| `GET` | `/api/crawls/{id}/pages` | List crawled pages with nested finding counters |
| `GET` | `/api/crawls/{id}/pages/{id}` | Get full page detail including Appwrite storage pointers, contacts, and findings |
| `GET` | `/api/crawls/{id}/pages/{id}/content` | Page Markdown/HTML/text content from Appwrite storage |
| `GET` | `/api/crawls/{id}/findings` | Retrieve paginated findings with category, severity, and zone filters |
| `GET` | `/api/crawls/{id}/findings/{id}` | Inspect full finding details with evidence DOM selector and proposed remediation |
| `PATCH` | `/api/crawls/{id}/findings/{id}` | Update finding review status (`open`, `approved`, `rejected`, `pending_review`) |
| `POST` | `/api/crawls/{id}/exports` | Create an asynchronous ZIP archive export job (`202`) |
| `GET` | `/api/crawls/{id}/exports/{export_id}` | Get export job status |
| `GET` | `/api/crawls/{id}/exports/{export_id}/download` | Download the finished export archive |
| `POST` | `/api/crawls/{id}/exports/{export_id}/cancel` | Cancel an export job |
| `POST` | `/api/crawls/{id}/exports/preview` | Create an export preview job (`202`) |
| `GET` | `/api/crawls/{id}/exports/previews/{preview_id}` | Get preview job status |
| `GET` | `/api/crawls/{id}/exports/previews/{preview_id}/events` | Preview SSE event stream (`text/event-stream`) |
| `POST` | `/api/crawls/{id}/exports/previews/{preview_id}/cancel` | Cancel a preview job |
| `GET` | `/api/crawls/{id}/paths` | Discovered URL paths for the crawl |
| `GET` | `/api/crawls/{id}/contacts` | Page contacts (emails/phones); `unique=true` dedupes, `total` is the full match count |
| `GET` | `/api/crawls/{id}/search` | Search pages; `total` is the full match count before pagination |
| `GET` | `/api/crawls/{id}/pages/{page_id}/links` | Incoming/outgoing links for a page |
| `GET` | `/api/crawls/{id}/failures` | Failed pages/tasks for the crawl |
| `GET` | `/api/crawls/{id}/statistics` | Crawl statistics rollup |
| `GET` | `/api/crawls/{id}/pages/{page_id}/metadata` | Page metadata |
| `GET` | `/api/crawls/{id}/artifacts` | Stored artifacts for the crawl |
| `POST` | `/api/url-rules/preview` | Preview include/exclude pattern decisions for sample URLs |
| `GET` | `/api/crawls/{id}/summary` | Aggregated rollup counts by category and severity with top 5 critical findings |
| `GET` | `/api/events` | Authenticated SSE stream for all crawls (`?crawl_id=` filters to one crawl; `Last-Event-ID` header replays from a cursor) |
| `GET` | `/api/crawls/{id}/events` | Authenticated SSE stream for one crawl (also available as `/events/stream`) |
| `GET` | `/` | Service probe |
| `GET` | `/health` | Liveness probe (always `200`): `status` is `healthy` or `degraded`, with per-dependency status for Redis, Postgres, and Appwrite under `dependencies` |
| `GET` | `/ready` | Readiness gate: `200` only when every core dependency is up, otherwise `503` |

Unknown crawl/page IDs return `404` on the inspection, findings, and pages endpoints (and on `GET /api/crawls/{id}`). Error responses use the RFC 7807 `ErrorResponse` shape.

### Service behaviour notes

- **Startup gating:** the API refuses to boot if any core dependency (Redis, Postgres, Appwrite) is down. Check `/health` for liveness and `/ready` for readiness.
- **Rate limiting:** all `/api` routes except login share a global limit of **600 requests / 60 s per IP**; exceeding it returns `429` with a `Retry-After` header. Login keeps its own stricter limiter (10 attempts / 60 s, fail-closed). If Redis is unreachable the global limiter fails open so a dead Redis cannot take the API down; `/health` reports Redis as down.
- **PEL janitor:** the pending-entries janitor runs inside the API lifespan (one janitor task per active crawl) when the embedded worker is enabled; it reclaims Redis stream entries left idle by dead workers.
- **Live events:** the persistence worker emits `crawl.progress` on every page persisted and `finding.available` per new finding; consolidation emits `crawl.status_changed` (to `finished`) and `crawl.completed`.
- **Exports:** an export job whose archive cannot be uploaded now fails (`failed` / `EXPORT_FAILED`) instead of completing without an archive.
- **Schema migrations:** database migrations run at boot via `init_db()`. Migration 2 adds `pages.html_file_id` (backfilled from `metadata ->> 'html_file_id'`), so HTML blobs have a database pointer and can be purged on delete.
- **Secret-bearing artifacts:** GitHub Actions `crawl-logs-*` artifacts created before the Phase 2 Redis-URL log redaction may contain the full Redis URL including its password. Treat them as secret-bearing and do not share or paste them raw.

---

## Directory Structure

```text
nexus-audit-crawler/
├── .github/workflows/
│   ├── ci.yml                     # Automated pytest & Docker build validation
│   ├── deploy.yml                 # Render deployment hook trigger
│   └── crawler_dispatch.yml       # Ephemeral GitHub Actions crawler runner
├── app/
│   ├── api/                       # FastAPI Query REST API
│   │   ├── routes/                # Endpoint route handlers
│   │   ├── app.py                 # Application factory
│   │   ├── deps.py                # Database & Redis dependency injections
│   │   └── schemas.py             # Pydantic request & response schemas
│   ├── audit/                     # Deterministic rule engine & taxonomy
│   ├── db/                        # Async SQLAlchemy engine
│   ├── mcp/                       # FastMCP server & HTTP client
│   ├── models/                    # PostgreSQL ORM models (Crawl, Page, AuditFinding)
│   ├── storage/                   # Appwrite storage client
│   ├── utils/                     # URL canonicalization, extraction, contacts
│   ├── main.py                    # Crawler worker manager
│   ├── orchestrator.py            # Seed publisher & PEL janitor
│   ├── persistence_worker.py      # Stream persistence consumer
│   ├── redis_client.py            # Redis key namespaces & Lua rate limiters
│   └── spider.py                  # Scrapling multi-session spider
├── scripts/                       # Database initialization and management scripts
├── tests/                         # Comprehensive pytest test suite (306 test functions)
├── .dockerignore
├── .env.example
├── .gitignore
├── Dockerfile
├── render.yaml                    # Render Blueprint Infrastructure-as-Code
└── requirements.txt
```

---

## Local Setup & Development

### 1. Prerequisites
- Python 3.12+
- Redis (or an [Upstash Redis](https://upstash.com/) instance)
- PostgreSQL (or a [Supabase](https://supabase.com/) project)

### 2. Installation
```bash
# Clone the repository
git clone https://github.com/JohnJodinho/nexus-audit-crawler.git
cd nexus-audit-crawler

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: .\venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Environment Variables
Copy `.env.example` to `.env` and fill in your credentials:
```bash
cp .env.example .env
```

The API owns operator sign-in; no third-party identity provider is used.
Generate a password hash with `python -m scripts.generate_api_password_hash`
and a signing secret with
`python -c "import secrets; print(secrets.token_urlsafe(48))"`. Configure
`API_OPERATOR_USERNAME`, `API_OPERATOR_PASSWORD_HASH`, and `API_TOKEN_SECRET`
in the environment or secret manager. The public `POST /api/auth/login` endpoint
checks the credentials and returns a signed bearer token valid for 60 minutes
(3600 seconds, `expires_in: 3600`).
The console must keep that token in memory only, not in local or session
storage; a reload or token expiry requires signing in again. Login attempts are
rate-limited through Redis. Protected API routes fail closed until the
credentials and signing secret are configured; `/health` remains public.

Set `API_CORS_ORIGINS` to the exact allowed browser origins. The code default
is four origins (`https://console.jouledynamics.me`, `http://localhost:5173`,
`http://localhost:5174`, `https://nexus-audit-console-five.vercel.app`); in
production it MUST be exactly `https://console.jouledynamics.me`, set in the
Render environment. A live preflight on 20 Dec 2026 showed
`http://localhost:5173` also allowed in production, so narrowing the Render
value is still an outstanding operator action. Add a local development origin
explicitly when needed. CORS is not an authentication boundary.

For SSE, use `DATABASE_LISTEN_URL` when the normal database URL uses a
transaction-mode pooler. The listener URL must use a direct or session-mode
PostgreSQL connection because SSE requires a persistent `LISTEN` connection.

### 4. Initialize Database Tables
```bash
python -m app.db.migrate
```
Database tables and migrations are also applied automatically by `init_db()` in
the API lifespan on boot, so a plain `uvicorn` start migrates as well.
Migration 2 adds the `pages.html_file_id` column (backfilled from page
metadata) so HTML blobs have a database pointer.

### 5. Running the Services

**Run the FastAPI REST Server:**
```bash
uvicorn app.api.app:app --reload --host 0.0.0.0 --port 8000
```
Interactive Swagger docs available at `http://localhost:8000/docs`.

**Run the Stream Persistence Worker:**
```bash
python -m app.persistence_worker --crawl-id default
```
In production the persistence worker runs embedded in the API process
(`RUN_EMBEDDED_WORKER=true`, the default); the standalone command above is
for local/manual runs. There is no separate background-worker service.
The worker commits each result together with its event notification and a
message-id marker before acknowledging the Redis stream entry. This makes
redelivery after an acknowledgement failure idempotent; the marker table grows
with the number of successfully persisted stream messages.

**Run Crawler Workers:**
```bash
export CRAWL_ID="default"
export GLOBAL_MAX_PAGES="15"
python -m app.main
```

---

## Running Automated Tests

```bash
pytest tests/ -v
```

---

## Observability (Phase 3 Part B)

Operational events that are not crawl-scoped and not API mutations are
recorded durably in `public.system_logs` (migration 3, model `SystemLog`
in `app/models/schema.py`, writer `app/observability.py`), with a 90-day
retention in the daily cleanup loop (`app/api/maintenance.py`). Structured
JSON lines are also emitted to stdout (Render logs) via `JsonFormatter`.

Rules: the writer is fire-and-forget and fails open (a dead database must
never take down the API); no secret value is ever written — Redis URLs are
reduced to scheme/host/port, bearer tokens are replaced, and `details`
keys matching `token|secret|password|api_key|apikey|key|auth` are dropped.
Health is recorded on state change / failure plus a 60 s heartbeat, never
per probe; rate-limit 429s are recorded once per burst. A boot failure
kills the process before it can write, so a boot-loop shows as the
*absence* of new health heartbeats after the last healthy probe.

Metrics are queries over `system_logs` (plus the existing tables), not a
second table:

```sql
-- errors per hour
SELECT date_trunc('hour', created_at), component, event_type, count(*)
FROM system_logs WHERE level IN ('ERROR','CRITICAL')
GROUP BY 1,2,3 ORDER BY 1 DESC;
-- SSE disconnects per day + median duration
SELECT date_trunc('day', created_at), count(*),
  percentile_cont(0.5) WITHIN GROUP (ORDER BY (details->>'duration_seconds')::float)
FROM system_logs WHERE event_type='sse_disconnect' GROUP BY 1;
-- Appwrite failures by operation
SELECT details->>'operation', count(*) FROM system_logs
WHERE component='appwrite' AND level='ERROR' GROUP BY 1;
-- health history
SELECT created_at, details FROM system_logs
WHERE event_type='health_check' ORDER BY created_at DESC LIMIT 100;
-- dispatch outcomes
SELECT details->>'dispatch', count(*) FROM system_logs
WHERE event_type='crawl_dispatch' GROUP BY 1;
-- login latency p95
SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY (details->>'duration_ms')::float)
FROM system_logs WHERE event_type='login_completed';
```

The console reports its own SSE disconnects via
`POST /api/telemetry/client-events` (authenticated, allowlisted
`event_type`, 202; see `src/lib/observability.ts` in nexus-audit-console).

---

## Containerization & Deployment

### Run with Docker locally
```bash
docker build -t nexus-audit-crawler .
docker run -p 8000:8000 --env-file .env nexus-audit-crawler
```

### Deploy to Render
This repository includes a [`render.yaml`](render.yaml) Blueprint:
1. Go to [Render Dashboard](https://dashboard.render.com/) → **Blueprints** → **New Blueprint Instance**.
2. Select this repository.
3. Provide your environment variables (`REDIS_URL`, `DATABASE_URL`, `APP_WRITE_*`,
   `API_OPERATOR_USERNAME`, `API_OPERATOR_PASSWORD_HASH`, `API_TOKEN_SECRET`,
   and `API_CORS_ORIGINS`). Configure `DATABASE_LISTEN_URL` if `DATABASE_URL`
   is not a direct or session-mode PostgreSQL connection.
4. Render will automatically spin up the `nexus-query-api` Web Service. It is
   the only service: there is no `nexus-persistence-worker` background worker.
   The persistence worker runs embedded in the API via `RUN_EMBEDDED_WORKER`
   (default `"true"`).

---

## License

MIT License.
