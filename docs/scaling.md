# Nexus Audit — Scaling Guide

**Status:** Live documentation, 20 Dec 2026, ~21:40 WAT.
**Scope:** backend `main` `baa49efd` (merge of PR #3, N4 fix), console
`main` `74bcad1f`. Companion doc: `docs/nexus-architecture.md`
(architecture, API contracts, worker lifecycle, schema, deployment).
**Sources:** `PHASE3_MEASUREMENT.md` (20 Dec 2026, 20:15–20:20 WAT) is
the source of **all performance figures** below. Figures were measured
on the pre-N4 build (`c6ffaf78`); no post-N4 measurement run exists yet.
Vendor limits are marked vendor-published, not measured.

## 7. Scaling guide

### 7.1 What "scale" means here, and what was actually measured

Scale has three distinct axes in this system, and they bottleneck
independently: **(a)** pages per crawl (bigger sites), **(b)** crawls at
once (concurrency), **(c)** API/read traffic (console + SSE + exports).
Phase 3 measured (a) retrospectively and (c) only for unauthenticated
endpoints at 5–10 concurrent requests. **(b) was not measured at all:**
no simultaneous crawls were run, and maximum simultaneous load was
deliberately not established against live production. Do not quote a
maximum crawl count from this document — §7.5 gives the procedure to
measure it instead.

### 7.2 Measured throughput (the only rates you may quote)

- **Steady state, largest crawl** (`69e8334e`, 113 pages, 3 workers,
  16 Nov, per-minute `fetched_at` buckets): **7–11 pages/min, peak 11/min**,
  once running; first page ~1 min after `started_at`. End-to-end for that
  crawl was only 4.0 pages/min because of ~1 min startup + consolidation
  tail — steady state is roughly double end-to-end.
- **Large crawls end-to-end:** ~4–6 pages/min (113 pp / 28m29s = 4.0;
  98 pp / 22m07s = 4.4; 69 pp / 14–19 min = 4.8–6.0; 49 pp / 11m38s = 4.2).
- **Small crawls end-to-end:** 6 pages in 121–178 s (mean 154 s, n=4),
  i.e. 2.0–3.0 pages/min — fixed overhead (~56 s queue+dispatch, ~35 s
  consolidation tail) dominates. `f37e70ca` fetched 6 pages in a 63.4 s
  span (~5.7 pages/min during the fetch phase, 2 workers).
- **Per-worker rate (derived, not directly measured):** 7–11 pages/min
  across 3 workers ≈ **2.3–3.7 pages/min per worker** at steady state on
  zibeh.ng; ~2.85 pages/min per worker on the small crawl (5.7 / 2).
  Treat as a planning range, not a constant — it varies with page size
  (1,620–102,703 markdown bytes in the measured crawl; the 102 KB CV PDF
  took a 10.3 s gap) and target-site speed.
- **GitHub Actions run durations** (§4.2): 6-page crawls 1m 01s–2m 04s;
  113 pages 12m 14s. The workflow `timeout-minutes` is 15 — a crawl
  whose spidering exceeds 15 min is killed by the workflow, not by the
  crawl logic. The 113-page run (12m 14s) is already close to that ceiling.

### 7.3 Measured resource headroom (idle / light load)

- **Render:** CPU mean **0.0121** (1.2% of 1 CPU), max **0.0448** (4.5%),
  38 samples 18:41–19:18 UTC 20 Dec; memory **158.2–159.3 MB, mean
  158.8 MB (~31% of the 512 MB free tier)**, 20 samples. Peak CPU
  (0.0448) was in the deploy window; 0.0430 at 18:47 as a crawl finished.
  `instance_count` / `http_request_count` metrics returned no data.
- **Upstash (20 Dec ~20:16 WAT):** `daily_net_commands` **10,544**
  (reads 9,616, writes 928); connections/min 0–42 (mean 18.7); keyspace
  25–38 keys (mean 30); throughput 0.24–2.13 req/s (mean 0.61); disk
  1.38–2.63 MB; current storage 2,079,639 bytes; daily bandwidth
  5,890,606 bytes. Latency p50/p99 all reported **0** — treat as
  unmeasured/sub-millisecond as reported by Upstash, not as a measured
  0 ms. Monthly counters as returned (8,902 total) are inconsistent with
  the daily figure (10,544) — different counters/windows; **do not
  combine them**.
- **Redis command mix (60-min window 19:18–20:17 WAT, per-minute series
  summed):** CLIENT 176,742; GET 109,995; HELLO 58,914; PING 49,522;
  PUBLISH 18,389; SADD 7,926; XADD 4,702; XACK 4,410; EVAL 3,105;
  INCR 2,863. Queue work (XADD+XACK ≈ 9,112) is **~2% of commands**;
  connection setup (CLIENT+HELLO+PING ≈ 285,176) is **~67%**. Per-minute
  CLIENT counts ran 2,208–3,714 even with no crawl active for most of
  the hour. **This is the single most important scaling fact in this
  document:** whatever breaks first under load will plausibly be Redis
  connection/setup overhead (and the Upstash free-tier command budget)
  before the queue itself saturates. The per-request Redis connection
  pattern (new pool/connection per request or poll) is the thing to
  profile before any scale-up claim. (Caveat: Upstash's per-minute
  series values summed over the hour; absolute totals are as returned
  by `redis_get_stats`. Also note Upstash does not bill `AUTH`, `HELLO`,
  `RESET`, `PING`, `SELECT`, `QUIT`, `INFO`, `CONFIG`, `COMMAND` — see
  §7.4 — so the billed-command impact of the churn is smaller than the
  raw 67% suggests; measure billed commands in the Upstash dashboard,
  not raw command counts.)
- **API latency (unauthenticated only, §2):** `/health` p50 0.582 s,
  p95 2.173 s (n=20); `/ready` p50 0.438 s (n=10); console SPA shell
  0.54–0.84 s (n=3). 5–10 concurrent unauthenticated requests: zero
  failures, zero 429s, no latency change (latency under 10-way
  parallelism 0.57–1.04 s, indistinguishable from idle). **Authenticated
  endpoint latency is unmeasured.**
- **Appwrite:** list-read p50 0.616 s (n=5); upload/download unmeasured.
- **Failure rates (historical):** page failure 0/6 on the newest crawl;
  1–2 failed per 49–113 pages on large crawls (~1.5–2.9%). No page failed
  in any crawl run on 20 Dec. DLQ: 14 rows, unchanged since Phase 1.

### 7.4 GitHub Actions worker limitations (precise)

These are the hard limits of the current worker design. Every one is
either in the workflow file, in the measured record, or vendor-published
(and marked as such).

1. **One-shot, no resume.** A run that dies (runner killed, timeout,
   manual cancel, Render restart for in-process workers) does not restart
   itself. Reclaimed PEL tasks wait for a janitor, but with no live worker
   they are never consumed. Recovery is manual: re-dispatch (Actions →
   run workflow with the crawl id) or cancel + recreate.
2. **Workflow timeout 15 min** (`timeout-minutes: 15` in
   `crawler_dispatch.yml`). The longest legitimate run measured is
   12m 14s (113 pages). A ~150-page crawl at steady state would hit the
   ceiling. This is the first hard wall for bigger crawls — before CPU,
   memory or Redis.
3. **GitHub hard caps (vendor-published, GitHub docs via search
   20 Dec 2026 — verify on docs.github.com before quoting):** a hosted
   job is cancelled at **6 hours** (run #2, 2 Sep 2026, ran **6h 0m 21s** —
   the longest run by far, next longest 12m 14s; it coincides with the
   era of the stuck `265a5820` crawl); a workflow run at 35 days; max
   256 matrix jobs per run; 20 concurrent jobs on GitHub Free (5 macOS).
   **Minutes:** standard runners in **public** repositories are free and
   unlimited (secondary sources, Dec 2026); on a private repository
   GitHub Free includes $12 of compute/month (~2,000 Linux minutes).
   Whether `JohnJodinho/nexus-audit-crawler` is public was **not**
   verified in this task — check the repo visibility before relying on
   the unlimited-minutes claim. Artifact storage 500 MB on Free
   (workflow uploads `app/logs/` per run, retention 14 days); cache
   10 GB per repo.
4. **Worker count input 1–4** (workflow input description). Default 2.
   Raising it past 4 requires editing the workflow input, not just the
   env var — and the per-runner CPU/memory (GitHub-hosted standard
   runner) is shared by all workers in the run, so workers 3–4 do not
   give a linear speedup. **Unmeasured:** no run with 4 workers exists
   in the record (max observed is 4 workers on `445b0ebc`, 24 pages,
   7.0 pages/min end-to-end — the fastest end-to-end rate in the table,
   but n=1 and confounded by site size).
5. **Runner startup dominates small crawls.** ~56 s from `crawl.created`
   to first worker activity (dispatch + runner startup + worker boot +
   Chromium install when the cache misses). You cannot make a 6-page
   crawl fast by adding workers; the floor is the startup + consolidation
   tail (~90 s combined).
6. **No isolation between crawls on a runner.** One run = one crawl
   (`CRAWL_ID` is a single namespace per run). Simultaneous crawls mean
   simultaneous runs; there is no shared worker pool and no cross-crawl
   scheduling. The API dedups only same-domain active crawls; different
   domains dispatch independently.
7. **Secrets surface.** The worker env carries `REDIS_URL`,
   `DATABASE_URL`, `APP_WRITE_*`, proxy secrets. The startup banner
   used to log the full Redis URL (N1, fixed Phase 2 — redacted now).
   Run artifacts (`crawl-logs-*`) remain secret-bearing until checked.
8. **`MAX_PAGES_PER_RUN = 100` (code default).** A crawl with
   `max_pages` above 100 is capped per run; finishing it needs another
   dispatch, which nothing does automatically today.

### 7.5 Bottlenecks, in order — and how to calculate maximum workers

Work through this list **in order** for a given machine/deployment.
Stop at the first binding constraint; that is your maximum. Every bound
below is either measured (§7.2–7.3), in code, or explicitly marked
unmeasured — nothing is estimated silently.

**Order: CPU → memory → Redis connections → Supabase connections →
Appwrite limits → Render limits → rate limits → free-tier limits.**

**1. CPU (first).** Measured: Render API idles at ~1.2% of 1 CPU (max
4.5% during a crawl finish) on a 0.1-CPU free instance — the API is not
CPU-bound at current load. **Worker CPU is unmeasured:** no per-worker
CPU figure exists (GitHub-hosted runner CPU is not instrumented in this
system). How to measure: run a crawl with `WORKER_COUNT=2`, record the
runner's CPU from the Actions log timings plus wall-clock per page;
repeat at 3 and 4. If pages/min per worker falls as workers rise, CPU
(or target-site throttling) is binding. Rule: `max_workers_cpu =
floor(available_vCPU / vCPU_per_worker_at_target_rate)` — fill in
`vCPU_per_worker` only from your measurement, not from this document.

**2. Memory.** Measured: Render API uses ~159 MB of 512 MB (31%) at idle
— ~353 MB headroom on the free tier. In-process fallback workers share
that same 512 MB with the API; each Chromium-backed worker is the
largest memory consumer in the system. **Worker memory is unmeasured:**
no per-worker RSS figure exists. How to measure: run the worker locally
or on a Docker host with `WORKER_COUNT=1..4` and record peak RSS per
worker (`/usr/bin/time -v` or container stats). Rule:
`max_workers_mem = floor((machine_RAM − API_RAM − OS_headroom) /
RAM_per_worker)`. On Render free, do not run in-process workers for
anything but the dispatch-failure fallback — that is what the fallback
is for. **Render free is 1 instance, 512 MB, no horizontal scaling:**
the API cannot be scaled by adding instances on this tier.

**3. Redis connections.** Measured: 0–42 connections/min (mean 18.7)
with no crawl active; keyspace 25–38 keys; throughput 0.24–2.13 req/s.
Upstash publishes **no connection limit on the free plan** (docs via
search, Dec 2026) and a **10,000 commands/sec** throughput ceiling.
The binding Redis quantity today is not connections but **commands**:
10,544/day measured, of which ~67% is connection-setup churn
(CLIENT/HELLO/PING) — and note HELLO/PING are **not billed** by Upstash,
so check billed commands in the Upstash dashboard, not raw counts.
Rule: `max_workers_redis = (billed_command_budget_per_day −
baseline_commands_per_day) / billed_commands_per_worker_per_day`.
Baseline and per-worker billed commands are **unmeasured** — measure
them in the dashboard during a crawl (commands/day with the crawl
running minus commands/day idle, divided by workers). If connection
churn is the problem, the fix is connection pooling/reuse in the API
and workers (profile the per-request pool creation first — §7.3), not
more workers.

**4. Supabase connections.** **Unmeasured — no figure exists in any
phase.** The API uses an async engine (pool size not stated in this
document — read `app/db/engine.py` for the pool configuration before
quoting it); the persistence worker commits one transaction per batch.
Supabase's transaction pooler (Supavisor) is in the path — it is the
reason Postgres LISTEN does not reach the API. How to measure:
`SELECT count(*) FROM pg_stat_activity` during a crawl, at each worker
count; watch for pool waits/timeouts. Rule: `max_workers_pg =
floor((pool_size − API_reserve) / connections_per_worker)`. Do not
raise worker count past the point where `pg_stat_activity` shows
saturation — a Postgres outage stalls persistence with results
accumulating unread in Redis (FM-08), and the backlog then drains on
recovery (idempotent), so the failure is a stall, not data loss.

**5. Appwrite limits.** **Unmeasured — no Appwrite free-tier numbers
were verified in this task, and upload/download latency was not
measured.** Known: 520 files / ~13.7 MB live; list-read p50 0.616 s;
uploads are one per page (markdown + HTML) plus one archive per export.
How to measure: time uploads during a live crawl (needs operator auth
or a write-scoped key — see `PHASE3_MEASUREMENT.md` §8 item 4); read
the Appwrite project's plan limits from its dashboard. Rule:
`max_workers_appwrite = (upload_throughput_limit) /
(uploads_per_page × pages_per_min_per_worker)`. A write-scope failure
is silent-stall shaped (FM-A4), not loud — monitor upload-failure
counts (Part B W-4), not just latency.

**6. Render limits.** Hard: **1 instance, 0.1 CPU, 512 MB, no disk,
spins down after 15 min idle, ~1 min wake, 750 instance hours /
workspace / month** (vendor-published). Measured API usage (§7.3) is
far inside these. The Render limit that binds first when scaling
crawls is not API CPU — it is that the **embedded persistence worker
and janitor live in this one container**: a restart kills them
(FM-20), and in-process fallback workers share its CPU/RAM. If you
outgrow free, the first paid step is a Starter instance (0.5 CPU,
512 MB, never sleeps) — but that still does not give you a second
instance or a separate worker service; those need a plan change plus
the architecture in §7.7.

**7. Rate limits.** Hard, in code: **600 req / 60 s per IP** on `/api`
(429 + `Retry-After`); login **10/min** fail-closed. The console's
polling + SSE traffic is far below 600/60 s by design; no 429 has ever
been observed. This binds API clients (and the console's polling
fallback: 10 s detail / 15 s list while SSE is down), not crawl
workers — workers do not call the API. If you add polling clients,
budget them: `600/60s = 10 req/s per IP` shared across everything
from that IP.

**8. Free-tier limits (the outer envelope).** Upstash free (vendor
docs, Dec 2026): 1 database, **250 MB data** (one table cell says
256 MB), **500,000 commands/month**, **10 GB bandwidth/month**,
10,000 commands/sec, 10 MB max request, 100 MB max record; commands
past the limit return an error; databases are archived after a minimum
of 30 days of inactivity. Measured usage (10,544 commands/day,
~2 MB storage, ~5.9 MB bandwidth/day) is ~2% of the monthly command
allowance if spread evenly — but the daily figure already exceeds the
old 10,000/day FAQ figure, which is why you plan against the dashboard,
not the FAQ. GitHub Actions: see §7.4 item 3 (public-repo unlimited
unverified for this repo; private-repo $12/month ≈ 2,000 Linux
minutes). Supabase and Appwrite free tiers: **not verified — check
their dashboards**; do not assume a number from this document.

**Worked example (planning arithmetic — uses only measured rates):**
a 100-page site at steady state 7–11 pages/min with 3 workers takes
~9–14 min of fetching, plus ~56 s startup and ~35 s consolidation tail
→ **~11–16 min end-to-end**. At 2 workers the fetch phase is
~5.7 pages/min (measured small-crawl rate) → ~18 min fetching. Doubling
workers from 2 to 3 bought ~1.5× steady-state throughput in the only
comparison available (113-page crawl at 3 workers vs 6-page crawl at 2
workers — different sites, so treat as indicative, not proof). The
15-min workflow timeout (§7.4 item 2) means a 100-page crawl at 2
workers is marginal and at 3 workers is comfortable — **the workflow
timeout, not CPU, is the binding constraint for a 100-page crawl today.**

### 7.6 What is unmeasured (do not estimate these — measure them)

| Quantity | Why it matters | How to measure (needs operator auth / John's go-ahead) |
|---|---|---|
| Authenticated API latency (list/detail/status/findings/pages/export round-trip), idle + loaded | The console's real latency; `/health` p50 0.58 s says nothing about it | Browser task with the saved login; `curl` + token, 20 sequential + 5/10 parallel per endpoint |
| Login latency re-check (L3: 9.783 s once) | Decides whether anything about auth needs changing | Timed login with the real password (John/parent); per-stage timings (Part B W-5) |
| Appwrite upload/download latency + failure rate | Upload is on the critical path of every page persist | Write-scoped key (John) or time uploads during a live crawl |
| Maximum simultaneous crawls / requests | The headline scaling number; deliberately not pushed live | Staged: 2–3 simultaneous small crawls from the console, then step up, with John's go-ahead; watch `pages_processed`, queue wait (§1 baseline 55.6 s for one crawl), `/health` latency. Do not exceed 3 simultaneous crawls without John's go-ahead |
| Queue depth, stream length, PEL size, consumer-group lag | The numbers that would settle "is the queue the bottleneck?" | Direct Redis access (Upstash console / `redis-cli` with the URL John holds) during a live crawl, or an MCP/tool addition — Upstash MCP exposes stats only |
| SSE frame latency / live progress delivery | Whether progress is actually live, not just eventually correct | Authenticated SSE stream open during a running crawl |
| Export download latency | Part of the operator's export workflow | Auth + a completed export |
| Per-worker CPU / memory | The inputs to the §7.5 calculation | Local/Docker run with `WORKER_COUNT=1..4`, peak RSS + CPU per worker |
| Supabase connection usage under load | §7.5 step 4 input | `pg_stat_activity` during a crawl at each worker count |
| Billed Upstash commands per crawl / per worker | §7.5 step 3 input | Upstash dashboard, crawl window vs idle window |
| Mid-run "Discovering…" wording (N3 live proof) | Last unverified N3 behaviour | Larger site (zibeh.ng, max pages 200, ~25 min) watched mid-run from the console |

### 7.7 Scaling beyond GitHub Actions (Docker + Celery on higher-spec hardware)

This is a **design direction, not an implemented change**. Nothing here
has been built, tested or costed. It exists so the engineer who outgrows
§7.4 knows what to preserve and what to change.

**When to consider it:** when any of these is true — crawls regularly
approach the 15-min workflow timeout; you need more than 4 workers per
crawl or sustained concurrency across crawls; runner startup (~56 s)
dominates your workload; you need a worker that survives a single run
and resumes; or the GitHub minutes/artifact budget binds (check repo
visibility first, §7.4 item 3).

**Target shape (preserve the architecture, replace the runner):**

```
API (Render, unchanged) ──dispatch──> Celery broker (Redis — same Upstash DB
                                        or a dedicated Redis) ──> Celery workers
                                        (Docker, higher-spec host: 2–4 vCPU,
                                        2–4 GB RAM per worker host)
                                        │ same code: app.main worker_loop,
                                        │ same Redis key namespace,
                                        │ same streams/groups
                                        ▼
                                   Upstash Redis (queues) → Render persistence
                                   → Supabase → Appwrite (unchanged)
```

**What to preserve exactly (these are load-bearing):**
- The Redis key namespace `crawl:{crawl_id}:…`, stream names, consumer
  groups (`audit_workers:{id}`, `audit_persist:{id}`), and the
  `workers_done` flag semantics — including the N4 lesson
  (`nexus-architecture.md` §4.6): the flag means production finished,
  and consolidation must be gated on the persistence streams draining,
  not on the flag. The shared drain gate `crawl_fully_drained` is in
  place since PR #3 (`baa49efd`) — do not scale workers past it or
  around it; more workers make the premature-finish race **more**
  likely, not less, if the gate is ever bypassed.
- The persistence contract: one Postgres transaction per batch, commit
  before XACK, idempotency via `processed_stream_messages`.
- PEL janitor semantics: `PEL_TIMEOUT_MS` 300 s, `MAX_RETRIES` 3, DLQ
  routing to both Postgres and the Redis DLQ stream.
- The startup gate and `/health`/`/ready` semantics on the API.
- Secret handling: redacted logging only (N1); the worker must never log
  a full `REDIS_URL`.

**What changes:**
- **Dispatch:** replace `dispatch_github_crawler` (workflow_dispatch)
  with a Celery task submission (or keep both behind a flag, with the
  GitHub path as fallback). The API's in-process fallback stays as the
  last resort — it must not become the primary path on a bigger host.
- **Worker lifecycle:** Celery workers are long-lived, not one-shot.
  Replace the "exit after 2 idle polls" + `workers_done` lifecycle with
  explicit task completion: a crawl's worker task ends when its stream
  drains, and `workers_done` is set by the task, not by process exit.
  Add worker health checks and a supervisor (systemd / Docker restart
  policy / Celery worker autoreload) so a dead worker is replaced —
  the property GitHub Actions lacks.
- **Concurrency model:** Celery concurrency (`--concurrency`) replaces
  `WORKER_COUNT` per host; scale by adding worker hosts, not by raising
  one host's count past its CPU/RAM (use the §7.5 calculation per host:
  measure per-worker CPU/RAM on the new hardware first — GitHub-runner
  figures do not transfer).
- **Broker:** keep Redis as the broker only if the command budget
  allows — remember §7.3: connection churn is ~67% of commands today.
  A dedicated Redis (or RabbitMQ) for Celery, separate from the crawl
  streams, isolates broker traffic from queue traffic and makes the
  Upstash budget govern only the crawl streams. If you keep one Redis,
  budget Celery's own commands (task publish/ack, heartbeats, result
  backend if used — prefer ignoring results or a separate result
  backend; do not store Celery results in the crawl Redis).
- **Rate limiting / politeness:** per-domain throttling
  (`MAX_CONCURRENT_PER_DOMAIN=2`) and the budget counter stay in Redis
  and stay per-crawl. On shared hardware, add a global per-target-domain
  throttle across crawls — today two simultaneous crawls of different
  sites share nothing, and two of the same domain are deduped, but
  nothing stops N crawls hammering N different paths of one host.
- **Observability first:** do not scale before Part B (or its equivalent)
  is live — at higher worker counts the failure modes that are silent
  today (R-0 class split, FM-A4 write-scope stall, N4 premature finish)
  become harder to diagnose, not easier. Part B is implemented on branch
  `phase-3-observability-backend` (remote head `a9605c9`, 20 Dec 2026),
  not yet merged — scaling before it merges means scaling blind.
  At minimum: per-crawl dispatch records, consolidation records,
  upload-failure counts, and health history (§4.7).

**What not to do:** do not "scale" by raising `WORKER_COUNT` to 8 on a
GitHub-hosted runner (shared runner CPU, workflow input caps at 4, and
no measurement supports it); do not move persistence out of the API
into the Celery workers without preserving commit-before-XACK; do not
add a second Render instance on the free tier (impossible) and call it
scaling; do not shard the Redis namespace per worker (the crawl id is
the namespace — sharding it breaks the janitor, the ledger and the
`workers_done` flag).

---

