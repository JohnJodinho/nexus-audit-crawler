# Nexus Audit — Architecture & Operations Guide

**Status:** Live documentation, 20 Dec 2026, ~21:40 WAT.
**Scope:** the system as deployed on backend `main` `baa49efd`
(merge of PR #3, the N4 drain-gate fix) and console `main` `74bcad1f`,
Render deploy `dep-dck3kvd9el5s73bd2j3g` (LIVE 20:29:51Z, 20 Dec 2026)
and Vercel production READY 19:41:24 WAT, 20 Dec 2026.
**Audience:** a new engineer who must understand, operate and scale Nexus Audit
without asking John.
**Companion docs:** `docs/scaling.md` (throughput, limits, how to calculate
maximum workers, scaling beyond GitHub Actions) and the console guide
`docs/console.md` in `JohnJodinho/nexus-audit-console` (console behaviour,
SSE client, progress rendering, frontend env vars).
**Sources (every number traces to one of these):**

| Source | What it grounds |
|---|---|
| `PHASE1_ISSUE_REGISTER.md` (§1 R-0, §3 L1–L13, §4 C-1–C-10, §5 N1, §7 N2, §8 Phase 2 status, §9 N3, §11 N4) | Findings, fixes, live incidents, per-issue status |
| `PHASE2_SUMMARY.md` | Merges, deploys, CORS narrowing, RLS job, N3/N4 records |
| `PHASE3_MEASUREMENT.md` (20 Dec 2026, 20:15–20:20 WAT) | **All performance figures in this document.** No other numbers are used for performance. Figures were measured on the pre-N4 build (`c6ffaf78`); no post-N4 measurement run exists yet, so they stand as the last measured values, not as re-verified post-fix values. |
| `PHASE3_FAILURE_MODES.md` (20 Dec 2026, ~20:16–20:40 WAT) | Failure modes FM-01–FM-20, FM-A1–FM-A7; observability design (Part B — specified there; implemented on branch `phase-3-observability-backend`, not merged — see caveat 3) |
| Backend code at `main` `baa49efd` (merge of PR #3) | Config defaults, key names, route list, lifespans, gates, the N4 drain gate |
| Console code at live `main` `74bcad1f` (verified by diff against the recon copy in this task — the recon copy was stale; console file cites below are live-main cites) | Console routes, SSE client, env vars |
| Vendor pricing/docs via web search, 20 Dec 2026 | Free-tier limits in `docs/scaling.md` §7 (Upstash, Render, GitHub Actions). Marked as vendor-published, not measured. Supabase and Appwrite free-tier numbers are **not** stated here — they were not verified; check the project dashboards. |

**What this document is not:** it is documentation only. No code was changed
to write it, no config, secret, env var or database row was touched, no crawl
was created, cancelled or deleted. The Phase 3 working papers it cites
(`PHASE3_MEASUREMENT.md`, `PHASE3_FAILURE_MODES.md`, the issue register)
live in the audit workspace, not in this repo; this guide cites their
figures and failure-mode ids (FM-01…) but does not duplicate them.

## Read-this-first caveats (do not skip)

1. **MCP is DEFERRED.** The 6 MCP tools (`app/mcp/server.py`) are stdio-only
   FastMCP (`mcp.run()`); there is no HTTP transport, no `/mcp` path in
   `/openapi.json`, nothing in `app/api/app.py` mounts MCP, and the Dockerfile
   CMD never starts the MCP server on Render. The tools are thin wrappers over
   the REST API (`app/mcp/client.py` → `GET /api/crawls/{id}/status`) and need
   operator auth anyway. An agent cannot get live progress from the deployed
   backend over MCP today. MCP transport/integration is to be revamped after
   Phase 3; this document records the current state only and proposes nothing
   for it.
2. **N4 is FIXED (merged PR #3, 20 Dec 2026 ~21:28 WAT).** The "Finished
before all data arrived" bug (register §11) is fixed on `main` `baa49efd`
and deployed live (`dep-dck3kvd9el5s73bd2j3g`, LIVE 20:29:51Z). One shared
drain gate, `crawl_fully_drained` (`app/persistence_support.py:322`),
now guards every auto-consolidation trigger and the manual consolidate
endpoint: `workers_done` AND task-group pending/lag 0 AND no processing
locks AND persistence-group pending/lag 0 on the results, telemetry and
DLQ streams. Manual consolidate returns **409 "crawl still draining"**
while the gate is false. The persistence worker no longer flips a
terminal crawl back to `running`, and consolidation no longer overwrites
the live `pages_processed` counter (final count is the max of the live
counter and the Page-row count). Note: the Redis consolidation lock
(`SET …:control:consolidating NX EX=120`) proposed in the fix design
was **not** part of the merged PR — duplicate protection is the gate
itself plus the early return on an already-`finished` crawl in
`_run_crawl_consolidation` (`app/orchestrator.py`). Live verification
of the fix itself is still open (see §4.6).
3. **Observability (Phase 3 Part B) is implemented on a branch, not
live.** `PHASE3_FAILURE_MODES.md` §B designs one new `system_logs`
table, a writer (`app/observability.py`), 8 wiring points and 12 tests,
plus a console reporter and a new backend endpoint
`POST /api/telemetry/client-events`. That work is implemented on branch
`phase-3-observability-backend` (remote head `a9605c9`, 20 Dec 2026
~21:48 WAT) — verified: `public.system_logs` via explicit versioned
migration 3, `app/observability.py` (`JsonFormatter`, fail-open
`record_event`, fire-and-forget `emit_event`, secret redaction,
burst-bounded 429s, health recording on state change / failure + 60 s
heartbeat), wiring W-1–W-8, `POST /api/telemetry/client-events`
(202, allowlisted `sse_disconnect` / `sse_reconnect`,
`component='console'`), and 12 new tests in
`tests/test_observability_phase3.py`. **PR #4 is open for it**
(https://github.com/JohnJodinho/nexus-audit-crawler/pull/4) and it is
NOT merged to `main` and NOT deployed (checked 20 Dec 2026 ~22:20 WAT). Until it merges, this document describes the
observability that **exists** on `main` today (§2, §4.7); it does not
describe Part B as if it were live.
4. **Authenticated measurements do not exist yet.** Phase 3 measurement could not
   authenticate (subagent cannot read the saved operator password or run a browser
   task). No fresh test crawl was run in Phase 3; authenticated endpoint latencies,
   login latency re-check, Appwrite upload/download latency, maximum load, queue
   depth/PEL size and SSE frame latency are all **unmeasured** — see `docs/scaling.md` §7.6 and
   `PHASE3_MEASUREMENT.md` §8. Every latency figure below is either an
   unauthenticated-endpoint measurement or a retrospective database figure, and is
   labelled as such.
5. **Live state snapshot (20 Dec 2026 ~20:15–20:20 WAT, from `PHASE3_MEASUREMENT.md` §7):**
   22 crawls (16 finished, 6 cancelled, 0 running, 0 queued); 630 pages;
   4,596 findings; 1,833 contacts; 32 `page_links` rows; `crawl_api_events`
   303 rows; 8 export jobs; 7 preview jobs. The 4 stale `running` crawls from
   Phase 1 (L4) are all cancelled. The 21 `assistant`-schema tables have RLS
   enabled with zero policies (Job 1, 20 Dec ~20:09–20:14 WAT); the Nexus
   backend never queries `assistant` (0 matches on live `main` `baa49efd`).
6. **No secret value appears in this document.** Redis hosts are given
   redacted (scheme/host/port only, no password), exactly as `/health`
   reports them. Never paste a full `REDIS_URL`, `DATABASE_URL`,
   `APP_WRITE_API_KEY` or `GITHUB_TOKEN` into a doc, log, PR or chat.
   Existing `crawl-logs-*` GitHub Actions artifacts (retention 14 days) are
   secret-bearing until checked (N1): the pre-Phase-2 startup banner logged
   the full Redis URL. Treat them as secret; report the host only.

---

## 1. Architecture and data flow (end to end)

### 1.1 The six parts

```
Operator ──browser──> Vercel console (console.jouledynamics.me)
                          │  REST + SSE, Bearer token, CORS single origin
                          ▼
Render free web service ── nexus-query-api (FastAPI, Docker, Python 3.12)
  │  lifespan: init_db() → startup gate → persistence manager + janitor manager
  │  (RUN_EMBEDDED_WORKER=true; there is NO separate worker service)
  ├──── GitHub Actions dispatch (workflow_dispatch, 204) ──> ephemeral runner
  │        ubuntu-latest, python -m app.main, 2 workers by default
  ├──── Upstash Redis (Nexus DB e496e35c-…): streams, sets, locks, flags, pub/sub
  ├──── Supabase Postgres (project ohpqgwgeejjltwjshamm, eu-west-1): durable state
  └──── Appwrite Storage (bucket nexus-audit-7637-ncx90): page markdown/HTML blobs
```

There is exactly **one** Render service (`nexus-query-api`, `srv-dabp5ngn74is73fvjgg0`,
plan free, Oregon, 1 instance). The Phase 1 draft's "separate persistence worker
service" never existed. The persistence worker and the PEL janitor run **inside**
the API process as asyncio tasks started by the lifespan (`app/api/app.py`).

### 1.2 A crawl, step by step

1. **Create.** Operator creates a crawl in the console → `POST /api/crawls`
   (Bearer token). The API:
   - dedups: an active crawl (queued/running/paused) for the same domain returns
     200 with `is_duplicate: true` and the existing crawl id; a new crawl returns
     201. A 300 s Redis seed lock (`SET NX EX=300`) also blocks an immediate
     recreate for the same domain.
   - commits the `crawls` row (`status: queued`, `pages_discovered: 1` — the
     seed counts as discovered, N3) plus a `crawl.created` event, **then**
     publishes the seed URL to Redis. (Ordering wart, FM-17: if the seed publish
     fails, the row already exists in `queued` with no seed and can never start;
     cancel and recreate. Nothing retries the publish.)
   - ensures the task consumer group exists, spawns the persistence consumer
     for the crawl, and dispatches GitHub Actions (`POST workflow_dispatch`,
     inputs `crawl_id` = the slug e.g. `crawl-da5d86b19859`, `worker_count`).
     A 204 means dispatched. On any dispatch failure (non-204, timeout,
     `GITHUB_TOKEN` unset) the API falls back to **in-process workers inside
     the Render container** (`run_workers_for_crawl`). A Render restart kills
     those workers with nothing re-dispatching them (FM-09/FM-20).
2. **Spider (GitHub Actions runner).** `python -m app.main` with `CRAWL_ID`
   from the dispatch input. Workers (default 2) read tasks from the task
   stream via `XREADGROUP` (group `audit_workers:{crawl_id}`), fetch pages
   (Scrapling / Patchright Chromium for stealth fetches), extract links,
   findings and contacts, and write:
   - new tasks → task stream (`XADD`);
   - results → results stream (`XADD`);
   - dropped-link telemetry → telemetry stream;
   - permanently failed tasks → DLQ stream + Postgres `dead_letter_queue`.
   Discovery accounting lives in Redis sets (`queued_fingerprints`,
   `visited_fingerprints`) and a budget counter. A worker exits after
   **2 consecutive idle polls** (`main.py:120-122`); an empty queue drains in
   ~11 s (run #21, R-0). When all workers drain, the last worker sets
   `crawl:{CRAWL_ID}:control:workers_done = "1"` with **TTL 7200 s (2 h)**
   (`main.py:538`). Runs are one-shot: a dead worker process does not restart.
3. **Persistence (Render, embedded).** The persistence manager
   (`run_multitenant_persistence_manager`, 8 s discovery loop) attaches one
   consumer per active crawl (discovered from Postgres non-terminal crawls
   plus a scan for `crawl:*:stream:audit_results` keys). The consumer reads
   the results/telemetry/DLQ streams via `XREADGROUP` (group
   `audit_persist:{crawl_id}`), uploads page markdown/HTML to Appwrite, and
   writes `pages`, `audit_findings`, `page_contacts`, `page_links`,
   `url_inventory` and `crawl_api_events` rows in **one Postgres transaction
   per batch, committed before XACK** — so a DB failure redelivers the message
   instead of half-persisting it. Idempotency: `processed_stream_messages`
   plus dedupe keys. Since Phase 2, any Appwrite upload failure **raises**
   (message not XACKed, redelivered); pre-Phase-2 it silently persisted a
   page with `markdown_file_id=None` (P0-1, 0 observed occurrences in 630 pages).
   The persistence worker also increments `pages_discovered` once per
   `URL_DISCOVERED` telemetry message (N3) and emits `crawl.progress` per
   page and `finding.available` per new finding.
4. **Consolidation (drain-gated since PR #3, N4 fix).** When the crawl is
   judged fully drained — the shared gate `crawl_fully_drained`
   (`app/persistence_support.py:322`): `workers_done` set AND task-group
   pending/lag 0 AND no processing locks AND persistence-group pending/lag 0
   on the results, telemetry and DLQ streams — `consolidate_crawl` sets
   `status: finished`, `finished_at`, final counts, stores the report in
   `crawls.config["consolidation"]`, and emits `crawl.status_changed` →
   `finished` **and** `crawl.completed`, with a Redis pub/sub wakeup.
   Before PR #3 this step was the N4 hazard (§4.6): three triggers treated
   `workers_done` as sufficient without checking the persistence streams,
   so consolidation could run while result messages were still unread.
5. **Read / export.** The console reads everything through the REST API and
   the SSE stream (§3). Exports (`POST /api/crawls/{id}/exports`) build a
   ZIP in Appwrite from the stored blobs; since Phase 2 an export with no
   archive **fails** (`EXPORT_FAILED`) instead of reporting `completed`
   (P0-2). Previews (`POST …/exports/preview`) render a preview job with
   its own SSE stream.

### 1.3 Timing shape (measured, `PHASE3_MEASUREMENT.md` §1)

For a 6-page crawl (n=4, jouledynamics.me): **121–178 s end-to-end, mean 154 s**.
The fixed overhead dominates small crawls:

| Stage (crawl `f37e70ca`, 6 pages, 2 workers, 20 Dec 19:44–19:47 WAT) | Elapsed since `crawl.created` |
|---|---|
| `started_at` (DB) | 1.6 s |
| First `telemetry.updated` (queue wait + dispatch + worker boot) | 55.6 s |
| First `page.available` / `crawl.progress` / `finding.available` | 67.0 s |
| First page `fetched_at` | 81.5 s |
| Last page `fetched_at` | 145.0 s |
| `crawl.completed` / `crawl.status_changed` (final) | 177.8 s |
| `finished_at` | 177.9 s |

Per-page cadence for that crawl: gaps 21.9, 8.9, 10.3, 10.8, 11.6 s
(mean 12.7 s; fetch span 63.4 s for 6 pages). Consolidation tail: last page
fetched → `finished_at` = **34.5 s**. All 35 findings carried `detected_at`
within 32.5 s of the first finding — findings are available ~67–99 s after
creation, well before the crawl finishes. Large crawls settle at
**~4–6 pages/min end-to-end**; steady state is higher (`docs/scaling.md` §7.2).
Export generation (historical, `export_jobs`): **4.1–90.5 s**, growing with
crawl size but with wide variance at the same size (69 pages: 30.1 vs 44.9 s;
113 pages: 23.2 vs 90.5 s). 3 of 8 historical exports failed, all on 9 Nov
(pre-Phase 2); none has failed since.

---

## 2. Each service and its responsibility

| Service | What it is | Responsibility | What it does NOT do |
|---|---|---|---|
| **Render backend** — `nexus-query-api` (`srv-dabp5ngn74is73fvjgg0`), free web service, Oregon, 1 instance, Docker, `python -m app.db.migrate && uvicorn app.api.app:app` | FastAPI Query API + embedded workers | All REST + SSE (§3); crawl creation, dedup, GitHub dispatch + in-process fallback; persistence consumers; PEL janitor; consolidation; exports/previews; auth; rate limiting; startup gate; retention cleanup | It does **not** crawl pages itself except via the in-process fallback. It does **not** run as more than 1 instance on the free tier. It has no persistent disk — local logs (`app/logs/`) are lost on restart. |
| **GitHub Actions worker** — workflow `Ephemeral Crawl Dispatch` (`.github/workflows/crawler_dispatch.yml`), `runs-on: ubuntu-latest`, `timeout-minutes: 15` | Ephemeral spider | Fetching, link discovery, extraction, findings/contacts detection; writes results/telemetry/DLQ to Redis; sets `workers_done` | It never touches Postgres or Appwrite directly. It never persists anything. It is one-shot: no restart, no resume. Manual path (empty `crawl_id`) seeds via `python -m app.orchestrator --url … --crawl-id … --depth …` (fixed Phase 2, P2-4). |
| **Upstash Redis** — Nexus DB `e496e35c-731e-44b9-b766-1f16a7126d78` | Queue, coordination, live events | Task/results/telemetry/DLQ streams; discovery + visited sets; budget counter; processing locks; domain throttles; `workers_done` flag; dedup seed lock; rate-limit counters; SSE pub/sub channels `crawl:{id}:events` / `crawl:all:events` | It is **not** durable state. Anything only in Redis (a flag, a stream message) is lost if the instance is replaced. The backend and the worker **must** point at the same instance — see §2.1. |
| **Supabase Postgres** — project `ohpqgwgeejjltwjshamm`, eu-west-1, `ACTIVE_HEALTHY` | Durable state | All tables in §5; event log (`crawl_api_events`); audit (`api_action_audit`); DLQ rows; idempotency markers; retention cleanup (30-day events, 365-day audit) | It is not a live-event transport: Postgres NOTIFY/LISTEN does **not** reach listeners behind Supabase's transaction pooler — SSE wakeups go through Redis pub/sub (N2). `DATABASE_LISTEN_URL` exists for a direct/session-mode connection if LISTEN is ever needed. |
| **Appwrite Storage** — bucket `nexus-audit-7637-ncx90` | Blob store | Page markdown (`md_…`), HTML (`html_…`), export archives (`exp_…`); screenshots (`shot_…`, 0 files live) and XHR/hydration payloads (`xhr_`/`hyd_`, 0 files live) by prefix | The frontend touches Appwrite **zero** times — all storage goes through the backend `AppwriteStorageClient`. The backend never lists the bucket in normal operation. |
| **Vercel console**, `console.jouledynamics.me` (project `prj_5g45gRauv5OqZgsCyMoJCat3C2x4`), production READY 19:41:24 WAT 20 Dec 2026 | Operator UI (React 19 + Vite, SPA) | Login (memory-only token), crawl list/detail, pages, findings, graph, inspection (paths/contacts/search/statistics/failures/artifacts), operations (telemetry/DLQ), exports, URL-rules preview; SSE live updates with reconnect + polling fallback; health banner on all pages including `/login` | It stores **no** crawl data and no credentials. It holds the token in memory only (`auth.tsx` `useState`): any reload forces re-login, and expiry (from `ACCESS_TOKEN_TTL_SECONDS`, an env var defaulting to 3600 s / 1 hour; 172800 s / 48 hours during testing) signs the operator out with "Session expired, please sign in again" (Phase 2, P2-6). There is no refresh endpoint. |

### 2.1 The R-0 lesson (the one rule that must never be broken again)

The backend reads `REDIS_URL` **only** from Render's env var; the GitHub
Actions worker reads it **only** from the repo secret
(`crawler_dispatch.yml:63`, the workflow's only source of `REDIS_URL`).
On 20 Dec 2026 Render's was updated to the new Upstash DB at 12:47 WAT and
the secret was not. Result: seed published to the new Redis (201), worker
fired (run #21, Success), drained an **empty** queue in 11 s, set
`workers_done` in the old Redis, and the crawl sat `queued` with 0 pages
for 21+ minutes with **no error anywhere** — a clean drain is not a failure.
Fixed when John updated the secret at 14:49 WAT; run #22 + a fresh crawl
finished in ~2 min with 6 pages. The stuck crawl could not be rescued by
the fix alone (flag TTL 2 h, auto-consolidation needs `pages_processed > 0`);
it had to be cancelled and recreated.

**Operator rule:** whenever `REDIS_URL` changes in one place, change it in
both places (Render env var **and** GitHub repo secret) in the same sitting,
then prove it with a fresh crawl that processes pages. Never paste the URL
value into chat, memory or any file. The Phase 2 guard that was supposed to
catch a recurrence — `/health` verifying Redis (L1, done) plus a
dispatch-time endpoint comparison — still has **no dispatch-time check**
(FM-01 observability gap; Part B wiring W-6 proposes logging the redacted
worker/backend Redis hosts per create).

### 2.2 Health, readiness and the startup gate

- `GET /health` (and `GET /`) always returns 200: `status` is `healthy`
  only when every dependency is up, otherwise `degraded`, with
  per-dependency detail (`redis` / `postgres` / `appwrite`). Measured idle:
  p50 **0.582 s**, p95 **2.173 s** (n=20); ~10% of idle samples exceeded
  2.1 s (max 2.533 s idle, 3.036 s under 5-parallel load) with no load
  applied — sporadic, consistent with free-tier scheduling, not load
  (`PHASE3_MEASUREMENT.md` §2). Render's health check hits `/health`
  (Docker `HEALTHCHECK` every 30 s, 5 s timeout, 3 retries).
- `GET /ready` returns 200 only when all dependencies are up, else 503
  with `status: "not_ready"`. Measured idle p50 **0.438 s** (n=10).
- **Startup gate (fail closed, Phase 2, L1/L10):** the lifespan runs
  `init_db()` (applies versioned migrations, §5.2) then
  `ensure_core_dependencies()` — Redis `PING`, Postgres `SELECT 1`,
  Appwrite `Storage.get_bucket`, each with a **5 s timeout**. Any failure
  raises `RuntimeError` and the process never serves traffic; Render
  restarts/crash-loops. Each dependency is logged (redacted) at boot.
  `/health` results are cached 5 s so Render's ~5 s probes do not hammer
  Appwrite. **Sharp edge (FM-A3):** Appwrite readiness needs bucket-**read**
  scope. A key without read scope fails boot even though uploads might work.
  The deployed key has read scope today (gate passed on both post-merge
  deploys, 18:10 and 19:40 WAT). Conversely a key with read but **no write**
  scope passes the gate and then stalls every crawl silently (FM-A4) — the
  highest-value detection gap in the Appwrite category; a boot-time
  write-scope probe (canary upload + delete) has been proposed but needs
  John's call because it writes to the live bucket.
- **No health history exists.** `/health` shows the current probe only.
  Boot-time results exist only in Render logs. Part B (not implemented)
  proposes persisting probe results on state change/failure plus a 60 s
  heartbeat so "was Redis down at 03:00?" becomes answerable.

---

## 3. API contracts

Authoritative contract: live `/openapi.json` (title "Nexus Audit Query API",
version 1.0.0; 53,428 bytes at the N3 check) and the route code at `main` `baa49efd`.
**Count note:** Phase 2 recorded 42 paths (39 under `/api` + `/`, `/health`,
`/ready`); a later N3 check reported 47 paths in live `/openapi.json`.
The discrepancy is unresolved in the sources — treat `/openapi.json` as
authoritative and do not quote a single path total from this document.
`GET /docs` and `GET /openapi.json` return 200 in production (L13).

### 3.1 Auth

- `POST /api/auth/login` — username + password (operator credentials).
  Response carries a Bearer token and `expires_in`, which follows
  `ACCESS_TOKEN_TTL_SECONDS` (env var, default 3600 s / 1 hour;
  172800 s / 48 hours during testing, decided 29 Dec 2026; at deploy
  time change the env var to 3600, or remove it, to revert to 1 hour,
  with no code change). The 900 s / 15 min figure in every pre-Phase-2
  doc was wrong, P1-5. Passwords are verified against a
  scrypt hash (`API_OPERATOR_PASSWORD_HASH`); scrypt itself measures
  ~0.067 s locally, so it does **not** explain the single observed 9.783 s
  wrong-password login (L3, Phase 1) — live candidates are the login
  rate-limit Redis round-trip and/or a cold free-tier Render instance, both
  unproven. Do not lower the scrypt cost on this evidence; profile first
  (Part B W-5 proposes per-stage login timings).
- Every `/api/crawls/**` route and `/api/events` requires
  `Authorization: Bearer <token>` (`require_authenticated_principal`).
  Unauthenticated calls return 401 (measured: `GET /api/crawls` without a
  token → 401 in 0.607–0.609 s). No refresh endpoint exists.
- **Rate limiting (Phase 2, P2-9):** global limiter 600 requests / 60 s
  per IP on `/api` (429 + `Retry-After`; `X-RateLimit-*` headers on success;
  fails **open** on Redis error — a dead Redis must not take the API down).
  Login keeps its own limiter: **10 attempts / 60 s per IP**, fails
  **closed** → 503 "Login is temporarily unavailable" (`auth_rate_limit.py`).
  Client IPs are SHA-256 hashed before use as Redis keys; no IP is logged.
  No 429 has ever been observed live. The Phase 3 load test (80 requests
  in ~31 s) never approached the limit.
- **Errors:** RFC 7807 `ErrorResponse` is the global handler. Unknown
  crawl/page returns **404** (Phase 2, P1-3 — pre-Phase-2 it was an
  unhandled 500 via `scalar_one()`). Validation failures are 422.
  `GET /api/crawls/{id}/pages/{page_id}/content` returns 503 "Content
  storage is temporarily unavailable" on Appwrite download failure, or 404
  `CONTENT_UNAVAILABLE` when the pointer itself is missing.

### 3.2 Endpoints (from the route code at `main` `baa49efd`)

Prefix `/api/crawls` unless noted. All crawl routes require auth.

| Method & path | Purpose |
|---|---|
| `POST /api/auth/login` | Operator login → token, `expires_in` follows `ACCESS_TOKEN_TTL_SECONDS` (default 3600; 172800 during testing) |
| `GET /`, `GET /health` | Liveness + per-dependency status (always 200; §2.2) |
| `GET /ready` | Readiness gate (200 / 503) |
| `POST /api/crawls` | Create crawl. New → 201; duplicate active crawl for same domain → **200** with `is_duplicate: true` (Phase 2, P2-1; pre-Phase-2 it was 201) |
| `GET /api/crawls` | List crawls. "Last updated" column renders `finished_at ?? started_at` (Phase 2, C-6) |
| `GET /api/crawls/{id}` | Crawl detail. **Auto-consolidates** when the shared drain gate `crawl_fully_drained` holds (PR #3, N4 fix) |
| `DELETE /api/crawls/{id}` | Delete crawl + purge **unreferenced** blobs with refcounting (shared blobs retained; Phase 2, P0-3). Blob delete failing mid-purge is untraced (FM-A6) |
| `GET /api/crawls/{id}/status` | Status + live counts. **Auto-consolidates** when the shared drain gate holds (PR #3, N4 fix). Returns `pages_discovered`, `discovery_complete`, `elapsed_seconds`, `pages_processed`, `pages_failed`, `findings_count`, `progress` |
| `GET /api/crawls/{id}/summary` | Summary; same live progress fields as `/status` (N3) |
| `POST /api/crawls/{id}/cancel` | Cancel a crawl |
| `POST /api/crawls/{id}/pause`, `POST …/resume` | Pause / resume |
| `POST /api/crawls/{id}/consolidate` | Manual consolidation. Returns `current_status: "finished"` (Phase 2, P1-6). **Drain-gated since PR #3 (N4 fix):** returns **409 "crawl still draining"** while `crawl_fully_drained` is false; an already-terminal crawl may be re-consolidated (idempotent re-finalisation) |
| `POST /api/crawls/{id}/retry-failed` | Requeue failed tasks; drains both the Postgres DLQ and the Redis DLQ stream (Phase 2, P3-6) |
| `GET /api/crawls/{id}/pages`, `GET …/pages/{page_id}` | Page list / page detail. List items carry `finding_counts` (dict) and `findings_count` (Phase 2, C-2) |
| `GET …/pages/{page_id}/content` | Page markdown content from Appwrite (503/404 cases in §3.1) |
| `GET …/pages/{page_id}/links`, `GET …/pages/{page_id}/metadata` | Link and metadata inspection. `page_links` write path fixed Phase 2 (L5): 0 rows in Phase 1 → 32 rows by 20 Dec 20:20 WAT |
| `GET /api/crawls/{id}/findings`, `GET …/findings/{finding_id}` | Findings. Items carry `page_url` (Phase 2, C-2 — pre-Phase-2 every finding rendered "No page URL returned") |
| `PATCH /api/crawls/{id}/findings/{finding_id}` | Update a finding's status |
| `GET /api/crawls/{id}/graph` | Crawl graph (counts; no renderer in the console) |
| `GET /api/crawls/{id}/entities`, `GET …/entities/graph`, `GET …/entities/{entity_id}/mentions` | Entity graph (Stage 4, 29 Dec 2026). Distinct PERSON and ORG entities with mention counts, the full graph with names resolved, and the chunks and pages that mention one entity, for citations. Read only; entities are written by the embed worker and the backfill script. |
| `POST /api/crawls/{id}/ask` | Ask a natural-language question about a crawled site (Phase 3, 29 Dec 2026). Answers from retrieved chunks only, with citations; "The site does not say" is a valid answer. With `multi_hop: true` (multi-hop reasoning, 29 Dec 2026) the question is split into at most 3 sub-questions, each retrieved with a 5 chunk budget and its own coverage check, and a people or role sub-question also follows the entity graph (PERSON nodes with has_role edges) for its answer. The response carries one hop per sub-question, each with its own verdict, answer and evidence. The split is done by the LLM (Groq, 29 Dec 2026 revert from OpenRouter; free tier only, primary openai/gpt-oss-20b, fallback qwen/qwen3.8-27b); the LLM never writes the answer. Failure handling: key not set means no request is made; 401 never retries; 404 tries the fallback model once; 429 waits the retry-after once (capped at 10 seconds) then tries the fallback model, and when both models return 429 the response carries llm_status rate_limited with the retry-after; 503/504 retry with backoff at most twice; a timeout is retried once. Every failure falls back to single-hop, so the whole question is one hop. No regex split anywhere. Enrichment on demand (Stage 5, 29 Dec 2026): when a retrieval pass does not cover the question, the LLM rewrites it into a short search query and retrieval runs once more with the rewritten query, at most once per (sub-)question; the answer still comes only from the retrieved chunks, and every enrichment failure keeps the original result. The response carries `enriched` and `enriched_query`. The key is set in Render as GROQ_API_KEY and is never committed. Smoke test: `PYTHONPATH="." python scripts/groq_decompose.py`. The reranker truncates each candidate to 1200 chars before the rerank call, because the reranker rejects a request when any query-plus-document pair is over its 512-token limit. |
| `GET /api/crawls/{id}/export` (singular) vs `GET …/exports/{export_id}` (plural) | Single-export fetch vs export-by-id. Route-ordering guard: the reserved id `previews` can never match `{export_id}` (Phase 2, P2-5) |
| `POST /api/crawls/{id}/exports` | Create an export job |
| `GET /api/crawls/{id}/exports/{export_id}`, `GET …/exports/{export_id}/download` | Export status / archive download. A download can be an empty file without warning if `content` is missing only in the old console path (Phase 2, P3-5 fixed the console side) |
| `POST /api/crawls/{id}/exports/{export_id}/cancel` | Cancel an export |
| `POST /api/crawls/{id}/exports/preview` | Create a preview job |
| `GET …/exports/previews/{preview_id}`, `POST …/exports/previews/{preview_id}/cancel` | Preview status / cancel |
| `GET …/exports/previews/{preview_id}/events` | Preview SSE stream (`text/event-stream`) |
| `GET /api/crawls/{id}/telemetry`, `GET …/dlq` | Telemetry / DLQ. Canonical keys `total_dropped`, `dropped_reasons`, `total_failed_tasks`, `items`, plus frontend-expected aliases (Phase 2, P1-2) |
| `GET /api/crawls/{id}/paths`, `GET …/search`, `GET …/contacts`, `GET …/statistics`, `GET …/failures`, `GET …/artifacts` | Inspection. Contacts: real `unique` dedup and DB total (Phase 2, P2-2). Search: `total` is the full match count, not the page size (Phase 2, P2-3) |
| `GET /api/events`, `GET /api/crawls/{crawl_id}/events`, `GET /api/crawls/{crawl_id}/events/stream` | SSE streams (§3.3) |
| URL-rules routes under `/api` (inspection router) | URL rule management/preview |

### 3.3 SSE design

- **Media type:** `text/event-stream` only. The OpenAPI schema is forced to
  `text/event-stream` for the four SSE paths (`app.py` custom OpenAPI);
  pre-Phase-2 it advertised `application/json` while returning a stream
  (P1-1), and the console's JSON `getCrawlEvents` call was removed.
- **Transport:** durable rows in `crawl_api_events` + a Redis pub/sub wakeup
  on `crawl:{id}:events` / `crawl:all:events`. Postgres NOTIFY is written in
  the same transaction but does **not** reach listeners behind Supabase's
  transaction pooler — if Redis is down, the stream effectively stalls and
  the client falls back to polling (FM-19). If both transports are down the
  stream cannot initialise → **503** "The event stream is temporarily
  unavailable."
- **Replay / resume:** `Last-Event-ID` is a **header only** (code
  `events.py:261`; docs that called it a query param were wrong, P3-1).
  It must be a non-negative integer (else 422). A cursor before the earliest
  retained event yields a `resync_required` frame with reason
  `event_cursor_expired`. Reads are bounded to the 30-day retention window
  and 200 events per batch. A DB read failure yields a `stream_error`
  frame (`{"retryable": true}`) and closes the stream.
- **Heartbeat:** the server waits on the wake event with a heartbeat
  interval (`_HEARTBEAT_SECONDS` in `events.py`); the listener connects to
  Postgres with a 5 s timeout.
- **Event names emitted by the backend** (code grep at `main` `baa49efd`):
  `crawl.created`, `crawl.status_changed`, `crawl.completed`,
  `crawl.progress`, `page.available`, `finding.available`,
  `finding.status_changed`, `telemetry.updated`, `dlq.updated`,
  `action.outcome`, `crawl.deleted`, `crawl.tasks_retried`.
  `crawl.progress` and `finding.available` are Phase 2 additions (N2);
  `crawl.stats_updated` is handled by the console but **never emitted** —
  a dead handler, harmless. Live mix for crawl `f37e70ca` (303-row table,
  20 Dec): `finding.available` 39, `telemetry.updated` 35,
  `page.available` 7, `crawl.progress` 7, `crawl.completed` 3,
  `crawl.status_changed` 3, `crawl.created` 1.
  **Payload rule (Phase 2):** `crawl.status_changed` payloads carry
  `"status"`; `crawl.progress` frames carry `pages_discovered` +
  `discovery_complete: false`; completion frames carry
  `discovery_complete: true`.
- **Console client** (`src/api/sse.ts`, live console `main` `74bcad1f` — see
  the console guide `docs/console.md` for the console-side detail): reconnects with
  doubling backoff to a **30 s cap**; Phase 2 added re-fetch of current
  status from REST on every reconnect, a **60 s inactivity timeout**,
  **max 5 retries** then a visible error state with Retry, and a polling
  fallback (**10 s** detail / **15 s** list) while the stream is down
  (P2-7, N2). Before Phase 2 it retried forever with no re-fetch, which is
  how a finished crawl displayed as Queued for 15 minutes (N2).
  **Gap:** an SSE disconnect still leaves no durable record anywhere
  (FM-16) — the console knows (pill changes) and the backend logs at most
  a debug line. Part B W-2/W-3 proposes server-side disconnect rows +
  client-side disconnect reports.

### 3.4 Status values — the corrected vocabulary

- **Crawl terminal status is `finished`.** `consolidate_crawl` sets
  `finished` (`consolidation.py:194`); `POST …/consolidate` returns
  `current_status: "finished"` (Phase 2, P1-6). Live DB: `finished` 13,
  `running` 4, `cancelled` 1 at Phase 1; **no `completed` status exists in
  the DB**. `completed` survives only in defensive reads and in
  export-job statuses (`completed`, `completed_with_errors`, `failed` /
  `EXPORT_FAILED`). Do not write `completed` as a crawl status anywhere.
- **Crawl lifecycle:** `queued` → `running` → `finished` | `cancelled`;
  `paused` exists as a state (pause/resume endpoints; dedup treats paused
  as active). `consolidating` **is** set by a real code path
  (`orchestrator.py:430-437` — the register's "never set" claim was wrong
  for it); only `draining` was never set (Phase 2 correction to P3-1).
- **`/status` next-action:** `wait` | `retrieve` | `none`
  (documented in the backend README, Phase 2).
- **Progress semantics (N3):** `progress` is still `processed / max_pages`,
  capped at 0.95 while running. `pages_discovered` is a **live count**
  (`max` of the Postgres count and the Redis ledger `SCARD`), seeded as 1
  at creation, +1 per `URL_DISCOVERED`; `discovery_complete` is false while
  discovery is still running (the count is then a running count, not a
  total) and true once the total is final (terminal status, or the
  workers-drained flag). `elapsed_seconds` is `started_at → finished_at`,
  or now. Console rendering rules (`src/lib/crawl-progress.ts`): "N
  processed · M discovered so far" while discovering, "N processed of M
  discovered" only when `discovery_complete` (or terminal); never "N
  processed of 0 discovered"; an actively processing crawl never reads
  "Progress unavailable" (Running shows "Discovering…" while
  `discovery_complete` is false). **Still unverified live:** the mid-run
  "Discovering…" wording — the 6-page crawl finishes in ~2 min, faster
  than a ~1 min check interval. It needs a larger site (zibeh.ng,
  ~100 pages, ~25 min) watched mid-run; the browser-watch plan is in
  `PHASE2_SUMMARY.md` (Phase 3 / N4 section). Note the plan's correction:
  set **Max pages: 200** at creation — the console form leaves it blank,
  which means the API default 15, and the crawl then finishes too fast
  to observe.

---

## 4. Worker lifecycle and Redis orchestration

### 4.1 Redis key map (all keys are `crawl:{crawl_id}:…`; `CRAWL_ID` is the namespace)

From `app/redis_client.py` at `main` `baa49efd`:

| Key | Kind | Purpose |
|---|---|---|
| `crawl:{id}:stream:audit_tasks` | Stream | Pending crawl tasks (URLs to fetch) |
| `crawl:{id}:stream:audit_results` | Stream | Extraction results awaiting persistence |
| `crawl:{id}:stream:dropped_telemetry` | Stream | Dropped-link telemetry events |
| `crawl:{id}:stream:dlq` | Stream | Dead-letter tasks (Redis side; mirrored in Postgres `dead_letter_queue`) |
| `crawl:{id}:set:queued_fingerprints` | Set | Discovered (queued) URL fingerprints — the N3 discovery ledger (`SCARD` = live discovered count) |
| `crawl:{id}:set:visited_fingerprints` | Set | Successfully processed URL fingerprints |
| `crawl:{id}:budget:tickets_dispensed` | Counter | Global page budget (Lua-guarded increment) |
| `crawl:{id}:lock:processing:{fingerprint}` | Lock | In-flight processing lock per URL |
| `crawl:{id}:throttle:domain:{domain}` | Counter | Per-domain concurrency throttle |
| `crawl:{id}:control:workers_done` | String, TTL 7200 s | Set by spider workers when the task stream drains — **production finished, not persistence finished (§4.6)** |
| `crawl:{id}:events` / `crawl:all:events` | Pub/sub channel | SSE wakeups |
| `api:ratelimit:{sha256(ip)}` | Counter | Global rate-limit window (600/60 s) |
| (dedup seed lock) | `SET NX EX=300` | Blocks recreate for the same domain for 5 min after a create |

Consumer groups: workers `audit_workers:{crawl_id}` on the task stream;
persistence `audit_persist:{crawl_id}` on the results, telemetry and DLQ
streams. Groups are created idempotently (`ensure_consumer_group`,
`ensure_persist_consumer_groups`) by the API at create time and by the
worker at boot.

### 4.2 Spider worker lifecycle (`app/main.py`)

1. Build Redis pool from `settings.REDIS_URL`; ensure the consumer group.
2. `worker_loop`: `XREADGROUP` with consumer name = worker id; on a
   message, fetch + extract; on success XACK; on failure, retry accounting
   up to `MAX_RETRIES` (default 3), then DLQ.
3. Idle: after **2 consecutive idle polls** the worker exits
   (`auto_exit_on_drain`). This is the normal end of a run, not an error.
4. On drain, set `workers_done = "1"` (`ex=7200`). If the flag cannot be
   set, the worker logs a warning and continues — the flag is best-effort.
5. The process then exits; GitHub Actions marks the run Success.
   Run durations (public Actions page, 20 Dec ~20:18 WAT): 6-page crawls
   **1m 01s–2m 04s** (runs #20–#24); 69-page crawls 4m 47s–4m 53s;
   98 pages 11m 09s; 113 pages 12m 14s. Run duration is consistently
   **shorter** than the DB crawl duration (e.g. run #24 1m 30s vs crawl
   `f37e70ca` 2m 58s): the Actions run covers spidering only; persistence
   + consolidation continue on Render after the run exits.

### 4.3 Persistence worker lifecycle (`app/persistence_worker.py`)

- One consumer task per active crawl, spawned by the persistence manager
  (8 s discovery loop, §1.2 step 3). `run_persistence_worker_for_crawl`
  with `auto_exit_on_drain=True`: reads the three streams via
  `XREADGROUP`; on empty reads increments an idle counter and, via
  `_handle_empty_read` → `auto_consolidate_if_drained`, may trigger
  consolidation (see §4.6 — this is one of the three premature triggers).
- Batch rule: **commit the Postgres transaction before XACK**. A failure
  anywhere in the batch raises before XACK, so the messages are
  redelivered. Idempotency via `processed_stream_messages` + dedupe keys
  makes redelivery safe. The homepage result of crawl `f37e70ca` was in
  fact persisted twice in one batch (duplicate message; 4 unique findings;
  counter 0→2 while only 1 Page row exists) — harmless, but it is the
  reason the console briefly showed "2 processed" for 1 page (N4 evidence).
- `process_result_message` sets the crawl row to `status="running"` on
  every page it persists — **except** a terminal crawl: since PR #3 it
  never resurrects a terminal crawl (the update is guarded to
  non-terminal statuses, `app/persistence_worker.py:328-343`). Before
  the fix it flipped already-`finished` rows back to `running` on each
  page (N4 aggravating defect).

### 4.4 PEL janitor (`app/orchestrator.py:130-`, `janitor_loop`)

- Started by the API lifespan via `run_multitenant_janitor_manager`
  (**60 s interval**, one task per active crawl). Pre-Phase-2 it was only
  reachable via the `--janitor` CLI flag, so in the deployed API stale PEL
  entries were never reclaimed (P1-4) — the direct cause of the 4 crawls
  stuck `running` since Aug/Sep 2026 (L4, now all cancelled).
- Behaviour: for each entry in the worker's PEL idle longer than
  `PEL_TIMEOUT_MS` (**300,000 ms = 5 min**, `config.py`), the janitor
  claims it (`XAUTOCLAIM`-style reclaim via `XREADGROUP` with consumer
  `janitor`, `min_idle_time=PEL_TIMEOUT_MS`), re-publishes it via XADD,
  XACKs the old entry. Tasks at/over `MAX_RETRIES` (3) go to the DLQ
  (Postgres `dead_letter_queue` + Redis DLQ stream).
- The janitor also runs `evaluate_crawl_completion` and can trigger
  consolidation. Since PR #3 `evaluate_crawl_completion` delegates to
  the shared gate `crawl_fully_drained` (`app/orchestrator.py:347-362`);
  there is one gate, not two (§4.5).
- **Staged kill test still outstanding** (Phase 1 §6 item 5): kill a worker
  mid-task in staging, wait > 5 min, check the task is reclaimed without a
  restart. Never stage this against production.

### 4.5 The completion gate — implemented as `crawl_fully_drained` (PR #3)

`crawl_fully_drained(redis, crawl_id)` (`app/persistence_support.py:322`)
is the single shared gate. It returns True only when **all** of these hold:

1. `workers_done` is set;
2. task stream: worker-group pending == 0 **and** unread lag == 0
   (via `XINFO GROUPS` lag — `XPENDING` alone misses the unread backlog,
   which is the proven FM-03 limitation the gate closes);
3. active processing locks == 0 (scan `crawl:{id}:lock:processing:*`);
4. persistence groups: pending == 0 **and** unread lag == 0 for the
   results, DLQ **and** telemetry streams.

Every auto-consolidation trigger goes through it: `GET /api/crawls/{id}/status`
(`status.py:69-71`), `GET /api/crawls/{id}` (`crawls.py:365-367`), the
persistence loop `auto_consolidate_if_drained`
(`persistence_support.py:446-448`), and the janitor
(`orchestrator.py:347-362`, which delegates to the same gate). The manual
consolidate endpoint uses it too (409 while draining, §3.2).

**What the merged fix does NOT include:** the Redis consolidation lock
(`SET crawl:{id}:control:consolidating NX EX=120`) proposed in the fix
design was not part of PR #3 — no such lock exists in the merged code.
Duplicate protection today is the gate itself (a second trigger cannot
pass it prematurely) plus the early return on an already-`finished`
crawl in `_run_crawl_consolidation` (`app/orchestrator.py`), which also
sets the row to `consolidating` while a consolidation runs. If duplicate
`finished` emissions ever reappear, the lock is the first thing to add.

### 4.6 The N4 lesson — `workers_done` means production finished, not persistence finished (fixed PR #3)

**Read this before touching consolidation.** The spider sets
`workers_done` as soon as the **task** stream drains, while result
messages are still sitting unread in the **results** stream. Before
PR #3, three auto-consolidation triggers treated that flag as sufficient
and never checked the persistence streams:

1. `GET /api/crawls/{id}/status` (`status.py:48-56`):
   `workers_done and pages_processed > 0` → consolidate.
2. `GET /api/crawls/{id}` (`crawls.py:356-366`): same gate.
3. Persistence loop `auto_consolidate_if_drained`
   (`persistence_support.py:323-347` → `crawl_streams_drained`, `:276-292`):
   `workers_done` OR task-group `pending==0 and lag==0` — the task stream
   only, never the results/telemetry/DLQ streams.

**Measured consequence (crawl `f37e70ca`, 20 Dec 2026, all UTC):**
consolidation #1 at 18:45:48.972 with `pages_processed: 1,
pages_discovered: 7` — **88.1 s before true completion** at 18:47:17.117
(6 processed / 8 discovered); consolidation #2 at 18:45:49.358, identical
payload, 0.386 s later (the console fires `getCrawl` + `getCrawlStatus`
in parallel, and both auto-consolidated); pages 682–686 then landed
18:46:02–18:46:44, findings 4 → 35, while the badge stayed Finished —
because the status endpoint forces `current_status = "finished"` whenever
`consolidated_report` exists, even as the persistence worker flips the row
back to `running` on each page. Consolidation #3 (final) at 18:47:17.116
corrected the counts, so the final DB row looks clean — the bug is visible
only in the event log. `PHASE3_MEASUREMENT.md` §6 quantifies it the same
way: "finished" signalled 88.1 s early, emitted twice 0.39 s apart;
`PHASE3_FAILURE_MODES.md` found a **third** emission in the same crawl
(the 18:47:17 pair), i.e. three `crawl.status_changed` → `finished`
emissions in total.

**The fix (PR #3, merged 20 Dec 2026 ~21:28 WAT, merge `baa49efd`,
deployed live 20:29:51Z):** the shared gate `crawl_fully_drained`
(§4.5) on all four triggers plus the manual endpoint (409 while
draining); `process_result_message` no longer resurrects a terminal
crawl; `consolidate_crawl` no longer overwrites the live
`pages_processed` counter (final count is the max of the live counter
and the Page-row count). New tests: `tests/test_n4_finish_race.py`
(21 tests; full suite 263 passed baseline → 284 passed on the branch,
0 failed).

**Operator consequences now that the fix is live:**
- A `finished` label is trustworthy at the moment it appears: counts
  must not move after the flip. If processed or findings climb after
  Finished, that is a new bug (or a pre-fix crawl) — record the
  before/after counts and times.
- The DB signature of a premature finish (pre-fix crawls only): more
  than one `crawl.status_changed` → `finished` (or `crawl.completed`)
  per crawl, or any `page.available` / `finding.available` /
  `crawl.progress` event after the first `crawl.completed`.
- **Still open:** live verification of the fix itself. The browser-watch
  plan in `PHASE2_SUMMARY.md` (fresh zibeh.ng crawl, Max pages 200)
  now doubles as the N4 verification: Finished must appear only once,
  with final counts already in place, and processed/findings must not
  change in the 2–3 minutes after Finished.

### 4.7 What is observable today (and what is not)

Already durable and queryable: `crawl_api_events` (per-crawl events,
30-day retention), `preview_events`, `dropped_telemetry`, `api_action_audit`
(authenticated mutations, 365-day retention), `dead_letter_queue`,
`processed_stream_messages`, `export_jobs` / `preview_jobs`, `/health` +
`/ready` (current probe only), Render logs (file logs `crawler.log`,
`crawler_errors.log`, `worker_system.log`, `spider_activity.log` —
lost on container restart; GitHub artifacts secret-bearing, N1).
**Not** recorded anywhere durable: SSE disconnects (FM-16), health-check
history (FM-04), dispatch outcome per crawl (FM-09), janitor reclaims
(FM-10), login timings (FM-06), Appwrite upload/download failures
(FM-A1/A2), consolidation runs (FM-03). That is the whole of Phase 3
Part B (specified in `PHASE3_FAILURE_MODES.md` §B, not implemented):
one `system_logs` table, 90-day retention, 8 wiring points, 12 tests.
**Status 20 Dec 2026 ~22:20 WAT: implemented on branch
`phase-3-observability-backend` (remote head `a9605c9`), NOT merged to
`main`; PR #4 is open
(https://github.com/JohnJodinho/nexus-audit-crawler/pull/4).** The branch adds the `system_logs` table
(migration 3), `app/observability.py`, wiring W-1–W-8 and
`POST /api/telemetry/client-events` (see caveat 3). Until it merges
and deploys, none of it is recorded in production. Do not present
Part B as live.

### 4.8 Tracing (Stage 2, in progress)

One trace per request, from the API route through every layer and
every model call, so any failure is explainable from its trace and
any success is explainable the same way. `app/tracing.py` holds
it: `configure_tracing()` builds the Langfuse client from the env
vars (`LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY`,
`LANGFUSE_BASE_URL`, `TRACING_ENABLED` in `app/config.py`) and is
called once in the app lifespan; `TraceIdMiddleware` makes a fresh
trace id per request, sets it in a context var, and adds it as the
`X-Trace-Id` response header, so every API response carries its
trace id. The ask response also carries `trace_id` in its body
(single-hop and multi-hop). Every LLM call is recorded as a
Langfuse generation with its model, inputs, outputs, token usage,
latency and status (`llm.decompose`, `llm.rewrite`), including
failures with their reason code. Every embedding, rerank and NER
call is recorded the same way (`embedding.embed`, `rerank.rerank`,
`ner.extract`). `app/reason_codes.py` lists every
structured reason code (`rate_limited`, `llm_unconfigured`,
`llm_auth_error`, `reranker_too_many_tokens`, `graph_hop_failed`,
and so on). Tracing is fail-open: with no Langfuse keys, or when
the client cannot be built, every tracing call is a no-op and the
API works exactly as before. The Langfuse client (v5, OTel-native)
exports OpenTelemetry spans to Langfuse Cloud; `trace_span()` opens
a span per layer under the request trace id. A failure response
carries a `reason` field with the structured code (and a short
detail): the ask and multi-hop responses when not answered or a leg
failed, each multi-hop hop on its own, and the retrieval payload
when a leg degraded. A leg that failed at request time is
propagated to the ask response; a configuration state
(`embedding_unconfigured`) is not, because the retrieval ran in its
configured mode. Console surfacing of the trace id and reason
follows in later Stage 2 work. Traces are read back through the
Langfuse MCP server (`https://cloud.langfuse.com/api/public/mcp`).

---

## 5. Database schema and storage design

### 5.1 Postgres — `public` schema (Supabase project `ohpqgwgeejjltwjshamm`)

Models in `app/models/schema.py` at `main` `baa49efd`. Live counts are 20 Dec 2026
~20:20 WAT (`PHASE3_MEASUREMENT.md` §7); Phase 1 counts (20 Dec ~13:55 WAT)
are shown where they changed, so a drift is visible rather than hidden.

| Table | Purpose | Live rows |
|---|---|---|
| `crawls` | One row per crawl. `id` UUID PK; `target_url`, `target_domain`; `status` (default `"running"` in the model — new rows are created as `queued` by the route); `started_at`, `finished_at`; `worker_count`; `pages_discovered`, `pages_processed`, `pages_failed`; `config` JSONB (holds the consolidation report under `config["consolidation"]`); `error`. **No `updated_at` column exists** (Phase 1, C-6 — the console's "Last updated" column therefore renders `finished_at ?? started_at`). | 22 (was 18) |
| `pages` | One row per successfully scraped page. `id` BIGINT PK; `crawl_id` FK → `crawls.id` `ON DELETE CASCADE`, indexed; `url`, `canonical_url` (indexed); unique (`crawl_id`, `canonical_url`); `path`, `status_code`, `extraction_methods`; `markdown_file_id`, `html_file_id` (added migration 2, Phase 2), `screenshot_file_id`; `markdown_byte_size`, `markdown_token_count`; `summary`; `json_state`, `hydration_state`, `xhr_payloads` (JSONB); `metadata` JSONB; `fetched_at`. **No `status` or `created_at` column** (L5). | 630 (was 612) |
| `audit_findings` | Findings per page. `page_id` FK → `pages.id`; the ORM relationship is correct — the Phase 1 "0 findings per page" display was a field-name mismatch (C-2), not a data bug. | 4,596 (was 4,491) |
| `page_contacts` | Extracted emails/phones per page. | 1,833 (was 1,197) |
| `page_links` | Discovered links per page. Was **0 rows despite 612 pages** in Phase 1 (L5); the spider now attaches `discovered_links` (Phase 2) — **32 rows** by 20 Dec 20:20 WAT. Whether 0 was a bug or an unused feature was never proven; the write path now populates it. | 32 |
| `graph_entities` | One distinct PERSON or ORG entity per crawl (Stage 4, migration 7, 29 Dec 2026). `name` is the canonical name as first seen, `label` PERSON or ORG, `source` ner or structure, `mention_count` is the number of chunks that mention it. Unique (`crawl_id`, `name`, `label`). | not counted |
| `graph_entity_mentions` | One entity occurrence per chunk (Stage 4, migration 7). Ties each entity to the chunks that evidence it, so answers built from the graph can cite them. Unique (`entity_id`, `chunk_id`). | not counted |
| `graph_edges` | One relation per entity pair (Stage 4, migration 7). `relation` is `co_occurs` (two entities in the same chunk, one edge per unordered pair per crawl, `weight` is the shared chunk count, `role` empty) or `has_role` (a PERSON with a role in an ORG, from team-page structure, one edge per person, org and role). Unique (`crawl_id`, `source_entity_id`, `target_entity_id`, `relation`, `role`). | not counted |
| `url_inventory` | Discovered URL inventory. | 504 (Phase 1) |
| `dropped_telemetry` | Per-link drop records with reason. Live reasons (20 Dec ~20:18 WAT, 4,050 rows, was 3,945): `OFFSITE_DOMAIN` 1,990; `DENY_LIST` 823; `CONTACT_EXTRACTED_PHONE` 498; `URL_DISCOVERED` 469; `CONTACT_EXTRACTED_EMAIL` 270. **Anomaly, unproven as a bug:** 739 rows (469 + 270) carry "dropped" reasons that read like successful work (`URL_DISCOVERED`, `CONTACT_EXTRACTED_EMAIL`). The count grew while the system was otherwise healthy. | 4,050 |
| `dead_letter_queue` | Permanently failed tasks with reason + task fields. All 14 rows: `spider_yielded_zero_items_or_blocked`, sampled `retry_count` 0 (unchanged since Phase 1). | 14 |
| `crawl_api_events` | Durable per-crawl event log (the SSE source of truth). Phase 1 found exactly 50 rows and noted a possible cap — **disproven**: 303 rows by 20 Dec 20:20 WAT; the 50 was a snapshot, not a cap. No cap mechanism is proven; the only deletion path is the 30-day retention cleanup. | 303 (was 50) |
| `preview_events` | Per-preview-job events. | 628 |
| `export_jobs` | Export jobs: status, result manifest, error code/message, archive pointer. Statuses: `completed`, `completed_with_errors`, `failed` (`EXPORT_FAILED`). 4 `completed_with_errors` + 1 `completed` + 3 `failed` (all 9 Nov, pre-Phase 2). Partial exports record missing items in `manifest["unavailable_content"]` / `manifest["asset_failures"]` inside the ZIP — the operator must open the archive to see them (FM-A5). | 8 |
| `preview_jobs` | Preview jobs. | 7 |
| `processed_stream_messages` | Idempotency markers for committed Redis messages. | 3,981 (Phase 1) |
| `api_action_audit` | Authenticated API mutations: actor, action, crawl/finding id, outcome, response status. 43 rows in Phase 1; 54 by 20 Dec 20:20 WAT. Latest action at that check: `POST /api/crawls` 18:44:24 UTC (`f37e70ca`). | 54 |
| (`_schema_migrations`) | Migration version table (single integer version). | — |

**`assistant` schema (21 tables) is not Nexus data.** It holds a copy/second
ingestion of ZIT website-assistant content (documents 65, chunks 302, links
117, release_chunks 274, release_links 114, releases 1, sources 1, api_keys 1,
audit_log 6, ingestion_runs 7, ingestion_events 14, traces 8, spans 8; 8
tables empty). RLS enabled on all 21 with zero policies, no FORCE RLS
(20 Dec ~20:09–20:14 WAT). The only live access path is a direct Postgres
connection as the `postgres` role (only role with any grant; `postgres` and
`service_role` bypass RLS). The Nexus backend never references `assistant`.
Whether any live process still writes to the Nexus copy is **unestablished**
(logs cannot prove it: statement logging off, 0 `assistant` mentions in 24 h
of `postgres_logs`). If one ever appears connecting as `anon`/`authenticated`,
it would see zero rows until a minimal policy is added — a deliberate,
visible failure, not silent corruption. `public.rls_auto_enable()` was
deliberately **not** restricted: it is an event-trigger function that cannot
be called directly (proven) and only auto-enables RLS on new `public`
tables; revoking PUBLIC EXECUTE risks breaking the `ensure_rls` trigger.
Full SQL, per-step verification and rollback statements are in
`PHASE2_SUMMARY.md` (RLS section).

### 5.2 Migrations

`app/db/migrations.py`, versioned with an advisory lock; applied at boot by
`init_db()` (Docker CMD runs `python -m app.db.migrate` first, then uvicorn).
Do **not** use `Base.metadata.create_all` for new tables — add an explicit
versioned step (the Part B spec states this for the proposed `system_logs`
table, migration 3 — **implemented on branch
`phase-3-observability-backend`, not yet on `main`**; see §4.7). Migration 2 added
`pages.html_file_id` (Phase 2, P0-3); confirmed live after the 18:10 WAT
deploy. Migration 1 is the baseline. Migration 5 added `pages.search_text`
and the generated `search_vector` (query layer Phase 1); migration 6 added
`page_chunks` (query layer Phase 2). Migration 7 added the entity graph
tables `graph_entities`, `graph_entity_mentions` and `graph_edges` (query
layer Stage 4, 29 Dec 2026): deterministic PERSON and ORG nodes from small
model NER and team-page structure parsing, mentions tying entities to
chunks for citations, and `co_occurs` plus `has_role` edges.

### 5.3 Appwrite storage design

- Bucket `nexus-audit-7637-ncx90`. **520 files, ~13.7 MB total**
  (13,667,156 bytes, Phase 1 count, unchanged at the Phase 3 check):
  `md_` 321, `html_` 194, `exp_` 5, `shot_` **0**, `xhr_`/`hyd_` **0**;
  MIME `text/plain` 307, `text/html` 194, `application/zip` 7,
  `application/octet-stream` 10, `application/pdf` 2; created 2026-08-29
  to 2026-12-20. 14 `md_`-prefixed files carry non-`text/plain` MIME types
  (minor live oddity, Phase 1 P3-7).
- **Pointer integrity (20 Dec ~20:20 WAT):** `pages` 630 rows —
  **630/630 have `markdown_file_id`**, **498/630 have `html_file_id`**,
  **0/630 have `screenshot_file_id`**. The newest crawl `f37e70ca`: 6/6
  pages have both `md_` and `html_` ids. The 132 pages without
  `html_file_id` predate migration 2 (column + write path); they are old
  rows, not failed uploads. No page is missing a markdown pointer — the
  P0-1 failure mode has **0 observed occurrences** across all 630 pages.
  All 320 distinct `markdown_file_id` values in Phase 1 existed in the
  bucket, 0 missing. **Caveat:** `html_` files (194 in bucket) could not be
  joined pre-migration-2 because the column did not exist (L5); HTML
  orphans from deleted crawls cannot be ruled out historically.
- **Content-addressed, shared blobs:** 612 pages → 320 distinct markdown
  ids in Phase 1 (top ids referenced 5×). DELETE therefore purges with
  **refcounting** (Phase 2, P0-3): a blob is deleted only when no surviving
  page references it. Exactly 1 unreferenced bucket file existed in Phase 1
  (`md_fingerprint123`, plainly a test file). No `storage_client.delete`
  call existed pre-Phase-2; the frontend's delete dialog copy promising a
  full purge was wrong until the fix.
- **Appwrite failure behaviour (post-Phase-2, FM-A1/A2):** upload failure
  (down, revoked key, unconfigured) raises in the persistence worker →
  message not XACKed → redelivered when Appwrite recovers; no operator
  action. Download failure → content route 503, export `_content_bytes`
  raise → whole export fails (`EXPORT_FAILED`); a single missing blob can
  fail an export of hundreds of pages. No retry is attempted on download.
  **List-read latency (measured, n=5):** p50 **0.616 s** (min 0.497 s, max
  0.775 s). **Upload/download latency and failure rate: NOT measured**
  (read-only key; no crawl ran in-window). 0 failures across every
  Appwrite call in the Phase 3 session.
- **Tooling trap (L9, FM-A7 — Appwrite-side, no backend fix applies):**
  Appwrite list-files ignores `limit`/`offset` (always the first 25;
  `--limit 100` still returns 25); `cursorAfter` works; bucket `totalSize`
  reports 0 despite 520 files / 13.7 MB. Any bucket inventory must use
  cursor pagination; never use `totalSize` as a count/size indicator.

### 5.4 Retention

`app/api/maintenance.py`, daily loop from the lifespan:
`crawl_api_events` older than **30 days** deleted; `api_action_audit`
older than **365 days** deleted. Part B proposes 90 days for the
(not-yet-built) `system_logs` table. Old events are deleted by design —
for audit purposes, query before the window closes; an SSE cursor older
than the earliest retained id gets `resync_required`.

---

## 6. Deployment model and configuration

### 6.1 Backend — Render

- **Service:** `nexus-query-api`, type web, runtime Docker,
  `dockerfilePath: Dockerfile`, plan **free**, region **Oregon**,
  `healthCheckPath: /health`, `autoDeploy: true` (`render.yaml`).
- **Deploy:** push to `main` → Render builds the Docker image
  (Python 3.12-slim, `pip install -r requirements.txt`) → CMD runs
  `python -m app.db.migrate && uvicorn app.api.app:app --host 0.0.0.0
  --port ${PORT:-8000}` (Render sets `PORT` dynamically; `PORT=8000` is
  the local default). Deploy takes ~55 s (measured: `dep-dck21kafngtc73feqh9g`
  LIVE 55 s after start). There is no staging environment and no blue/green:
  a merge to `main` deploys. An earlier auto-deploy was cancelled as a
  duplicate of the deploy-hook deploy on the N3 merge — harmless.
- **Free-tier shape (vendor-published, Dec 2026 — verify on Render's
  pricing page before quoting):** 0.1 CPU, 512 MB RAM, 1 instance, no
  persistent disk, 750 instance hours / workspace / month, spins down
  after 15 min without inbound traffic, ~1 min to wake. Measured live
  usage is far inside it (`docs/scaling.md` §7.3). A restart wipes local files and kills
  in-process workers (§4, FM-20).
- **CI:** `.github/workflows/ci.yml` — "Run Test Suite" and "Validate
  Docker Build" checks run on PRs (both passed pre-merge for PR #2).
  `deploy.yml` exists alongside `crawler_dispatch.yml`.

### 6.2 Frontend — Vercel

See the console guide (`docs/console.md` in
`JohnJodinho/nexus-audit-console`): Vercel project, build/validate/test
commands, test baselines, frontend env vars, SSE client and progress
rendering. The backend-relevant facts: the console is the only
production CORS origin (`https://console.jouledynamics.me`); it holds
the operator token in memory only and stores no crawl data.

### 6.3 Environment variables — backend (every var, where it lives, what breaks)

Sources: `app/config.py` (defaults), `.env.example` at `main` `baa49efd`,
`render.yaml` envVars. **No values are given here** — names only.
"Render" = Render env vars on `nexus-query-api`; "Secret" = GitHub repo
secret on `JohnJodinho/nexus-audit-crawler`; "Local" = `.env` / shell.

| Variable | Default (code) | Lives in | If wrong / missing |
|---|---|---|---|
| `REDIS_URL` | `redis://localhost:6379/0` | **Render env var AND GitHub repo secret — must be the same URL** | Split = R-0: crawls stuck `queued`, worker drains empty, no error (§2.1). Empty secret → worker falls back to `localhost:6379/0` and fails to connect (run would fail, not silently drain). Wrong host in either place = same silent symptom. |
| `DATABASE_URL` | `""` | Render env var; GitHub secret (worker env) | Empty → API cannot start (startup gate / `init_db` fails); worker cannot persist. Wrong project → writes land in the wrong Supabase project. |
| `DATABASE_LISTEN_URL` | `""` | Render env var (optional) | Empty → SSE falls back to Redis pub/sub (normal today). Only matters if Postgres LISTEN is ever used. |
| `API_OPERATOR_USERNAME` | `""` | Render env var | Empty → nobody can log in. |
| `API_OPERATOR_PASSWORD_HASH` | `""` | Render env var | Wrong/empty → login always 401. Generate with `python -m scripts.generate_api_password_hash`. Never store a plaintext password here. |
| `API_TOKEN_SECRET` | `""` | Render env var | Wrong/empty → tokens cannot be issued/verified; login breaks. Generate with `secrets.token_urlsafe(48)`. Rotating it invalidates all live sessions (memory-only anyway). |
| `API_CORS_ORIGINS` | 4 origins: `https://console.jouledynamics.me`, `http://localhost:5173`, `http://localhost:5174`, `https://nexus-audit-console-five.vercel.app` | Render env var | **Production must be exactly `https://console.jouledynamics.me`** — narrowed live 20 Dec 18:09 WAT (deploy `dep-dck0nb8m7kps73bnc0i0`). The code default still lists all 4; a Render value that reverts to the default re-opens localhost origins in production (proven live pre-narrowing by OPTIONS preflight, P3-1). `allow_credentials=False` always; no `access-control-allow-credentials` header is sent (L12). |
| `ENABLE_EXPORT_FEATURES` | `true` | Render env var | `false` → export routes are not mounted at all. Keep `false` only during deployment smoke tests (per `.env.example` comment). |
| `APP_WRITE_PROJECT_ID` | `""` | Render env var; GitHub secret | Wrong → Appwrite calls fail; gate fails boot (`get_bucket` raises) if the project is unreachable. |
| `APP_WRITE_API_ENDPOINT` | `https://cloud.appwrite.io/v1` | Render env var; GitHub secret | Wrong → all storage calls fail; gate fails boot. |
| `APP_WRITE_API_KEY` | `""` | Render env var; GitHub secret | Missing → storage unconfigured: uploads return `""` in the client and the persistence caller raises (Phase 2) → crawls stall on first result, redelivery loop forever. No read scope → gate fails boot (FM-A3). Read but no write scope → boots fine, every persist fails silently (FM-A4). |
| `APP_WRITE_BUCKET_ID` | `""` | Render env var; GitHub secret | Wrong/missing → `get_bucket` fails → gate fails boot; uploads/downloads fail. |
| `WORKER_COUNT` | `2` | `render.yaml` (`"2"`); GitHub workflow input (default `"2"`, range 1–4) | Higher → more parallel fetching per crawl (see `docs/scaling.md` §7 for how to choose). Render's value governs in-process fallback workers; the workflow input governs Actions workers. They are independent — set both if you change it. |
| `GLOBAL_MAX_PAGES` | `50` | `render.yaml` (`"50"`); workflow input `max_pages` (default `"15"`) | Caps pages per crawl. Note the mismatch: the console form leaves Max pages blank = API default 15 for a console-created crawl, while the render default is 50 and the workflow manual default is 15. A zibeh-scale run needs Max pages 200 set explicitly at creation. |
| `MAX_PAGES_PER_RUN` | `100` | Code default; workflow does not set it | Caps pages per worker run. A crawl larger than this needs more than one run/dispatch to finish (not automatic — see `docs/scaling.md` §7.4). |
| `MAX_DEPTH` | `2` | `render.yaml` (`"2"`); workflow input (default `"2"`) | Deeper → exponentially more URLs discovered per crawl; the main lever on crawl size alongside max pages. |
| `MAX_RETRIES` | `3` | Code default | Higher → failed tasks retried more before DLQ; longer tail on a flaky target. |
| `PEL_TIMEOUT_MS` | `300000` (5 min) | Code default | Lower → janitor reclaims faster, but risks reclaiming a task a slow worker is still processing. Higher → longer stall after a worker death. |
| `MAX_CONCURRENT_PER_DOMAIN` | `2` | Code default | 0 disables per-domain throttling. Higher → faster per-site crawling, more load on the target (and more likely to be rate-limited/blocked by it). |
| `CRAWL_ID` | `"default"` | Worker env (GitHub workflow sets it from the dispatch input; local shell for manual runs) | **Must match between the API-created crawl and the worker.** Both sides use the identical crawl-id string as the Redis key namespace; a mismatch is a silent empty drain exactly like R-0, except the Redis instance is right and the namespace is wrong. |
| `HOSTNAME` | `""` (falls back to machine hostname) | Worker env | Cosmetic — identifies the worker container in logs. Empty is fine. |
| `RUN_EMBEDDED_WORKER` | `"true"` (single shared default, Phase 2 P1-8) | `render.yaml` (`"true"`) | `"false"` → no persistence consumer and no janitor inside the API: crawls never persist and PEL entries are never reclaimed. There is no separate worker service to pick this up — this is the only persistence path on Render. |
| `PORT` | `8000` (Dockerfile `ENV`) | Render sets dynamically; shell/local | Read by uvicorn/Docker CMD, not by Python code. Wrong locally → server listens on the wrong port; on Render it is set for you. |
| `SCREENSHOT_ENABLED` | `false` | Code default | `true` enables screenshot capture (0 `shot_` files exist live; screenshot path is effectively unused). |
| `SCREENSHOT_FULL_PAGE`, `NETWORK_IDLE_TIMEOUT_MS`, `PAGE_SETTLE_DELAY_MS` | `true` / `3000` / `0` | `.env.example` only | **UNUSED / RESERVED — defined in `config.py` but never read by any code path at `main` `baa49efd`.** Do not rely on them to change behaviour. Listed in `.env.example` only so the names are not reintroduced as live settings. |
| `DYNAMIC_INTERACTION_ENABLED`, `DYNAMIC_MAX_SCROLL_STEPS` (12), `DYNAMIC_MAX_INTERACTIONS` (40), `DYNAMIC_SETTLE_MS` (500) | see defaults | Code defaults; `.env.example` | Read by `app/spider.py`. Govern scroll/interaction behaviour on dynamic pages. |
| `DATACENTER_PROXIES`, `RESIDENTIAL_PROXIES` | `[]` (empty = local IP) | GitHub secrets (comma-separated URLs) | Empty → graceful degradation to the local (runner) IP. Wrong values → fetches fail or are blocked; proxy credentials in these values are secrets — never log them. |
| `GITHUB_REPO` | `JohnJodinho/nexus-audit-crawler` | Code default; `.env.example` | Wrong → dispatch POSTs to the wrong repo (404 → in-process fallback, silently). |
| `GITHUB_TOKEN` | `""` | Render env var | Unset → dispatch is skipped ("skipping automatic cloud runner dispatch") and the crawl runs in-process on Render (FM-09). Revoked/expired → non-204 → same fallback. |
| `GROQ_API_URL` | `https://api.groq.com/openai/v1` | Code default | Wrong → the LLM client posts to the wrong base and every multi-hop split fails, falling back to single-hop. The default is correct; do not change it. |
| `GROQ_API_KEY` | `""` | Render env var | Empty → the LLM is not configured and every multi-hop question falls back to single-hop (the ask still works, with one hop). Wrong/revoked → 401, loud failure, no retry, single-hop. This is a secret: never commit it, never print it, never log it. Set it in Render only. |
| `GROQ_MODEL` | `openai/gpt-oss-20b` | Render env var (optional; code default) | The primary model for the multi-hop split. Groq free tier only, never a paid model. RPM 10, RPD 100, TPM 8K, TPD 200K. Wrong slug → 404, and the client tries the fallback model once. |
| `GROQ_FALLBACK_MODEL` | `qwen/qwen3.8-27b` | Render env var (optional; code default) | Tried once when the primary model returns 404, or 429 after waiting the retry-after once. Groq free tier only, never a paid model. RPM 10, RPD 100, TPM 8K, TPD 200K. If it also returns 429, the client raises LLMRateLimitError and the response carries llm_status rate_limited with the retry-after. |
| `GITHUB_WORKFLOW_FILE` | `crawler_dispatch.yml` | Code default | Renamed workflow → dispatch 404 → in-process fallback. |
| `NEXUS_API_URL` | `http://localhost:8000` | `.env.example` only; read by `app/mcp/client.py`, **not** by `app/config.py` | Wrong → MCP tools (stdio, deferred) call the wrong API base. Irrelevant to the deployed API. |

### 6.4 Environment variables — frontend

See the console guide (`docs/console.md` in
`JohnJodinho/nexus-audit-console`, § "Environment variables"). The one
backend-relevant fact: `VITE_API_BASE_URL` must point at the Render API
(`https://nexus-query-api.onrender.com`); the console cannot load
otherwise.

### 6.5 Deployment checklist (operator runbook, short version)

- **Deploy the backend:** merge to `main` (PR, John merges; never push
  directly to `main`, never merge your own PR). Watch the Render deploy
  (~55 s); confirm `/health` 200 with all three dependencies `ok` and
  `/ready` 200; confirm the deploy commit matches the merge commit.
  Docs-only PRs (like this guide) deploy nothing — Render only rebuilds
  on code changes to `main` — but the same merge rule applies.
  If the startup gate fails, the service crash-loops — read the Render
  logs for the one-per-dependency boot line; fix the dependency (or its
  key scope), not the code.
- **Deploy the console:** merge to `main`; Vercel production deploys
  automatically; confirm `https://console.jouledynamics.me` returns 200
  and serves the SPA shell.
- **Change `REDIS_URL`:** update Render env var **and** GitHub secret in
  the same sitting (§2.1), then prove with a fresh crawl.
- **Change CORS:** edit the Render env var only (code default is not
  production); production must be exactly
  `https://console.jouledynamics.me`; verify with an OPTIONS preflight.
- **Rotate a secret:** update it everywhere it lives (Render + GitHub
  secret + local `.env` where applicable) before the old one stops
  working; rotating `API_TOKEN_SECRET` signs everyone out (memory-only
  sessions, so the impact is one re-login).
- **Cancel a stuck crawl:** console, or `POST /api/crawls/{id}/cancel`
  with the operator token. The janitor recovers PEL tasks; it does **not**
  finish stale rows — those need an explicit cancel (L4/FM-05).
- **Never:** paste a secret value into chat, a file, a PR or a log;
  download a `crawl-logs-*` artifact raw (N1); delete a crawl to "fix" a
  stuck one without checking the bucket impact (refcounted purge exists,
  but a delete is irreversible); run a load test or a staged failure
  test against production without John's go-ahead.

---

## 7. MCP query server (Stage 3)

The backend also serves a Model Context Protocol server at `/mcp`,
so an MCP client (an agent, an IDE, a chat tool) can ask questions
about a crawled site and read crawl data without calling the REST API
directly. The MCP server is the same FastAPI process, the same
database, and the same GraphRAG query layer; it is a second front
door, not a second system.

### 7.1 Endpoint and transport

- **URL:** `https://nexus-query-api.onrender.com/mcp` (streamable
  HTTP, MCP Python SDK `FastMCP`). A client connects with
  `streamable_http_client`, sends `initialize`, then `tools/list` and
  `tools/call` as JSON-RPC over POST. The session is stateful: the
  server keeps a session per client and the client sends the session
  id on later requests.
- **Mounting:** the SDK's streamable HTTP app serves its endpoint at
  `/mcp` itself, so it is mounted at the root of the FastAPI app and
  placed last in the route list, after `/api/*`, `/health`, `/` and
  `/ready`, which all match first. Mounting it under `/mcp` would put
  the endpoint at `/mcp/mcp`. The mount is skipped when the MCP SDK
  is not installed, so startup never fails on a missing extra.
- **Session manager:** the SDK's session manager must run for `/mcp`
  to serve requests. Its own lifespan never runs for a mounted
  sub-app, so the FastAPI lifespan enters it (`app/mcp/http.py`,
  `get_mcp_session_manager`). Without it every MCP request fails
  with "Task group is not initialized".
- **DNS rebinding protection:** the SDK defaults to allowing only
  `localhost`, `127.0.0.1` and `[::1]` hosts (with a port). A client
  connecting to any other host gets `421 Misdirected Request`. The
  tests connect to `http://localhost:8000` for this reason.

### 7.2 Auth and scopes

- **Bearer operator JWT only.** The same token the console uses
  (`POST /api/auth/login`). The eval token is not accepted on `/mcp`,
  and there is no anonymous access: a request with no token, or a
  bad token, is rejected with 401 before any MCP handling.
- **Two scopes.** `read` (ask and read tools) and `full` (everything,
  including starting a crawl). The scope is requested at login
  (`POST /api/auth/login` with `"scope": "read"` or `"full"`,
  default `full`; anything else is 422) and carried as a `scope`
  claim on the token. The login response echoes the granted scope.
  Tokens issued before scopes existed carry no claim and default to
  `full`. An unknown scope value on a token is rejected with 401.
- **Enforcement.** A read-scoped token calling a write tool gets a
  tool error, not a silent success: `start_audit` requires `full`
  and a read token calling it is refused. The scope check runs
  inside the tool (`require_mcp_scope`), with the principal carried
  on a context variable set by the auth middleware for the request.
  The stdio path (no HTTP principal) allows all tools, because there
  is no token to check; the HTTP endpoint always sets a principal.

### 7.3 Tools (11)

Read tools (`read` scope):

| Tool | What it does |
| --- | --- |
| `ask` | Ask a natural-language question about a crawl. Same GraphRAG path as `POST /api/ask`: routing, hybrid retrieval, coverage gate, LLM enrichment on demand, multi-hop split (max 3 sub-questions) and graph hop for people and role questions. Returns verdict, answer, evidence with citations, route, enrichment, trace_id, and a reason code when the answer is not_stated or a leg degraded. |
| `retrieve_chunks` | Retrieve the top chunks for a query on a crawl, with scores. Same retrieval as `POST /api/retrieve`, plus the trace_id. |
| `list_crawls` | List crawls (same payload as the REST list endpoint). |
| `list_entities` | List the extracted entities for a crawl. |
| `get_entity_graph` | The entity graph for a crawl: people and organisations plus edges. |
| `get_audit_status` | Status of a crawl (same as the REST status endpoint). |
| `get_audit_summary` | Summary of a crawl. |
| `get_audit_findings` | Findings of a crawl. |
| `get_finding` | One finding by id. |
| `get_page_audit` | Audit of one page. |

Write tool (`full` scope):

| Tool | What it does |
| --- | --- |
| `start_audit` | Start a crawl for a URL. The only write tool. |

The five new query tools (`ask`, `retrieve_chunks`, `list_crawls`,
`list_entities`, `get_entity_graph`) run in process against a
database session (`app/mcp/query.py`). The six pre-existing audit
tools still call the REST API over HTTP with no auth header, a
pre-existing gap that is out of Stage 3 scope; those calls 401
against the live API.

### 7.4 Tracing

MCP ask calls are traced like REST ask calls: the `ask` tool runs
inside an `mcp.ask` span, and the model calls underneath (decompose,
rewrite, embedding, rerank, NER) land as Langfuse generations on the
same trace, so an MCP answer can be followed end to end in Langfuse
by its trace_id, exactly as a console answer can.

### 7.5 Example (Python, MCP SDK)

```python
import asyncio
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

async def main():
    token = "OPERATOR_TOKEN"  # from POST /api/auth/login, scope read or full
    async with streamable_http_client(
        "https://nexus-query-api.onrender.com/mcp",
        headers={"Authorization": f"Bearer {token}"},
    ) as (read_stream, write_stream, _get_session_id):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            result = await session.call_tool(
                "ask",
                {
                    "crawl_id": "84a9f694-8c8e-5a87-87d2-7e1b58485c2f",
                    "question": "What is this business about, and who are the key decision makers?",
                    "multi_hop": True,
                },
            )
            print(result.content[0].text)

asyncio.run(main())
```

The answer is the same JSON the REST ask endpoint returns, with a
citation per claim. A read-scoped token can run this example; it
cannot call `start_audit`.

### 7.6 Tests

`tests/test_mcp_scopes.py` (13 tests: scope rank, claim round-trip,
default full, old token without a claim, unknown scope rejected,
`require_scope` 403, `require_mcp_scope` behaviour, login accepts
and returns a scope, login rejects an unknown scope with 422).
`tests/test_mcp_query.py` (9 tests: the five new tools with mocked
query functions, reason passthrough, read token cannot start a
crawl, full token can, read token can ask). `tests/test_mcp_http.py`
(5 tests: a real MCP client over ASGI transport lists all 11 tools,
ask returns a cited answer, a read token cannot call a write tool,
a read token can call read tools, no token is rejected with 401).

---

## 8. Quick reference (one page)

- **Live URLs:** console `https://console.jouledynamics.me` ·
  API `https://nexus-query-api.onrender.com` ·
  API docs `https://nexus-query-api.onrender.com/docs` ·
  health `…/health` · readiness `…/ready`.
- **Repos:** backend `JohnJodinho/nexus-audit-crawler` (`main` `baa49efd`) ·
  console `JohnJodinho/nexus-audit-console` (`main` `74bcad1f`).
  Docs: backend `docs/nexus-architecture.md` (this file) +
  `docs/scaling.md`; console `docs/console.md`.
- **Infra:** Render `nexus-query-api` (free, Oregon, 1 instance) ·
  Supabase `ohpqgwgeejjltwjshamm` (eu-west-1) ·
  Upstash Nexus DB `e496e35c-…` ·
  Appwrite bucket `nexus-audit-7637-ncx90`.
- **Terminal crawl status:** `finished` (never `completed` for crawls).
- **Token:** lifetime from `ACCESS_TOKEN_TTL_SECONDS` (default 3600 s / 1 hour; 172800 s / 48 hours during testing), memory-only, no refresh.
- **Rate limits:** 600 req/60 s per IP (`/api`); login 10/min fail-closed.
- **Measured:** 6-page crawl 121–178 s (mean 154 s); steady state 7–11
  pages/min (3 workers); `/health` p50 0.58 s; Render CPU ~1.2%, RAM
  ~159 MB / 512 MB; Upstash 10,544 commands/day, ~67% connection churn.
- **Unmeasured:** authenticated latencies, login re-check, Appwrite
  upload/download, max simultaneous crawls, queue depth, SSE latency,
  per-worker CPU/RAM, Supabase connections, billed Redis commands
  per crawl.
- **Known open items:** N4 **fixed** (PR #3, `baa49efd`) — live
  verification of the fix still open (zibeh.ng watch plan);
  observability Part B implemented on branch
  `phase-3-observability-backend` (remote head `a9605c9`), not merged;
  PR #4 is open
  (https://github.com/JohnJodinho/nexus-audit-crawler/pull/4); mid-run "Discovering…" wording unverified live;
  FM-A6 delete-purge failure untraced; `dropped_telemetry` anomaly
  (739 rows with success-like reasons) unproven.
- **Never:** paste a secret anywhere; change `REDIS_URL` in only one
  place; push directly to `main`; merge your own PR; run load/staged
  failure tests against production without John's go-ahead.

## 9. Sources and traceability

- `PHASE1_ISSUE_REGISTER.md` — issue register incl. §8 Phase 2 status,
  §9 N3, §11 N4.
- `PHASE2_SUMMARY.md` — merges/deploys, CORS, RLS job, N3/N4 records,
  zibeh.ng browser-watch plan.
- `PHASE3_MEASUREMENT.md` — all performance figures (§0–§9, Appendix).
- `PHASE3_FAILURE_MODES.md` — FM-01–FM-20, FM-A1–FM-A7, Part B
  observability spec (not implemented), §5 blocker.
- Backend code at `main` `baa49efd` (merge of PR #3, N4 fix):
  `app/config.py`, `app/api/app.py`, `app/api/routes/*`,
  `app/redis_client.py`, `app/main.py`, `app/orchestrator.py`,
  `app/persistence_worker.py`, `app/persistence_support.py`,
  `app/models/schema.py`, `app/db/migrations.py`,
  `app/api/health_checks.py`, `app/api/maintenance.py`,
  `app/api/rate_limit.py`, `app/api/auth_rate_limit.py`,
  `.github/workflows/crawler_dispatch.yml`, `render.yaml`, `Dockerfile`,
  `.env.example`.
- Console code at live `main` `74bcad1f` (verified by diff in this task;
  the recon copy used for Phase 3 was stale — live `src/api/sse.ts` and
  `src/lib/crawl-progress.ts` carry the Phase 2 SSE/progress behaviour
  plus `onReconnect`/`onStreamFailed` callbacks, `StreamOptions` and
  malformed-frame diagnostics): `src/App.tsx`, `src/api/sse.ts`,
  `src/api/client.ts`, `src/config.ts`, `src/lib/crawl-progress.ts`,
  `.env.example`, `package.json`. Full console-side detail lives in
  `docs/console.md` in the console repo.
- Vendor limits (Dec 2026, via web search — re-verify on the vendor
  pages before quoting): Upstash Redis pricing/billing docs
  (upstash.com/docs/redis/overall/billing); Render free-tier docs;
  GitHub Actions billing + limits docs. Supabase and Appwrite
  free-tier numbers are intentionally absent (not verified).


## About these docs

This guide was written as Phase 3 documentation in the audit workspace
(`PHASE3_DOCUMENTATION.md`, 20 Dec 2026) and moved into the repos on
John's go-ahead ("Merge PR #3 and approve the repo work", 20 Dec 2026
~21:27 WAT). The split follows the plan recorded in that file: backend
`docs/nexus-architecture.md` (this file) + `docs/scaling.md`, and the
console section as `docs/console.md` in the console repo. The Phase 3
working papers themselves (measurement, failure-modes register, issue
register, Phase 2 summary) stay in the audit workspace; this guide cites
them by name and section rather than duplicating them.

When the system changes, update the doc in the same PR as the code
change where the change is behaviour-visible, and keep the header
**Scope** line (backend + console main SHAs, deploy ids) current.
At the time of writing, Phase 3 Part B observability is implemented on
branch `phase-3-observability-backend` with PR #4 open (not merged); when
that PR merges, caveat 3 and §4.7 must be updated to say so and the deploy
id recorded — until then they must keep saying "branch, not live".
