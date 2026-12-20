# Nexus Audit — Phase 2 Backend Fixes: Status Notes

**Branch:** `phase-2-fixes-backend` (from live `main` `b1b61637`, verified 20 Dec 2026)
**Repo:** `JohnJodinho/nexus-audit-crawler` — backend only. No PR opened (coordinator opens PRs).
**Workdir:** `~/workspace/proactivity/nexus-audit-recon/phase2/backend`
**Pytest:** baseline (pristine copy) **201 passed, 4 failed** → after fixes **235 passed, 3 failed**.
The 3 remaining failures are pre-existing and unrelated to this pass: 3×
`fakeredis` has no Lua `eval` (`test_redis_client.py` ReservePageTicket ×2,
DomainSemaphore ×1). The 4th baseline failure (`expires_in == 900` in
`test_api_auth.py`) was the P1-5 stale-doc value encoded in a test and is
fixed by asserting the canonical 3600.
**New tests:** `tests/test_phase2_fixes.py` — 32 tests, all passing.
**OpenAPI paths:** 42 total (39 under `/api` + `/`, `/health`, `/ready`).
Live `main` had 41; the draft's 44 was an over-count. +1 is the new `/ready`.

## New live bug (SSE/status) — root cause, from the backend side

Fresh crawl `crawl-9599d56473c6` (`ce466d91-1095-557c-837d-bbf3734a99a8`)
finished in the DB at 15:19:15 UTC on 20 Dec 2026 (6 pages, 0 failed) but
the console showed Queued / 0 pages for a 15-minute watch with the live
badge RECONNECTING. Live `crawl_api_events` for that crawl (checked
read-only): `crawl.created`, 7× `page.available`, many
`telemetry.updated`, 1× `crawl.completed` — and **no `crawl.status_changed`
row at all**, no `crawl.progress`, no `crawl.stats_updated`, no
`finding.available`. Backend causes found and fixed in this pass:

1. The persistence-worker auto-consolidation path
   (`persistence_support.auto_consolidate_if_drained` → `consolidate_crawl`)
   emitted only `crawl.completed`, never `crawl.status_changed`, so a
   console keyed on status transitions had nothing to react to.
2. `consolidate_crawl` never passed a Redis client to `append_crawl_event`,
   so no Redis pub/sub wakeup fired for completion. Postgres NOTIFY is the
   only other wakeup, and it does not reach listeners behind Supabase's
   transaction pooler (LISTEN/NOTIFY is not supported there).
3. Most `append_crawl_event` call sites passed no Redis client, so Redis
   wakeups almost never fired for API-emitted events either.
4. `crawl.progress` / `crawl.stats_updated` / `finding.available` were never
   emitted anywhere, although the console handles all three.

Fixes: consolidation now emits `crawl.status_changed` (→ `finished`) **and**
`crawl.completed` with a Redis client whenever one is in scope; the
persistence worker emits `crawl.progress` (pages_discovered/processed/
failed/progress/latest_url) on every page persisted and `finding.available`
per new finding; every API call site that has a Redis client now passes it
(`crawls`, `control`, `status`, `findings`, `persistence_support`).
Residual: `app/api/audit.py` (`action.outcome`) has no Redis client in
scope, so it still relies on Postgres NOTIFY + the SSE stream's 15 s
re-read; `action.outcome` is not one the console patches live state from.
The console-side RECONNECTING badge itself (stream drops) could not be
proven from the backend alone — a live-browser check of the SSE stream
after deploy is still needed.

## Per-issue status

| Issue | Status | What changed |
|---|---|---|
| P0-1 Appwrite upload swallowed | FIXED | `persistence_worker.py`: markdown/HTML/XHR/hydration upload failures now `raise` (the old comment promised a re-raise that was never there); an empty file ID from an unconfigured client is treated as failure. `appwrite_client.py`: every `upload_*` now logs an error (not silent `""`) when unconfigured. A page is never persisted with `markdown_file_id=None` as a success; the Redis message is not XACKed and is retried. |
| P0-2 export without archive | FIXED | `exports.py::_finish_export`: empty/None `upload_bytes` result now marks the job `failed`/`EXPORT_FAILED` and raises (the surrounding `_run_export` also records the failure); a job can no longer be `completed`/`completed_with_errors` with no archive. |
| P0-3 DELETE orphans blobs | FIXED | `crawls.py::delete_crawl` now collects the crawl's blob pointers before the ORM cascade and deletes each Appwrite blob whose refcount is 0 across surviving pages (`markdown_file_id`, `html_file_id`, `screenshot_file_id`, export archives) and surviving pages' XHR/hydration JSONB pointers. Markdown IDs are content-addressed and shared, so blobs still referenced by a surviving crawl/export are retained. HTML purge is possible: migration 2 adds `pages.html_file_id` (see below) and the delete reads the column, falling back to `metadata.html_file_id` for pre-migration rows. Docstring/message now describe exactly what is purged/retained/failed, with counts in `details`. Throwaway `select(Page)` removed. |
| N1 Redis URL in logs | FIXED | `redis_client.py::redacted_redis_url()` (scheme/host/port only) and `main.py:505` logs the redacted form. Grep found no other place logging a URL/token/password. Existing `crawl-logs-*` artifacts remain secret-bearing (they predate this fix). |
| L1/P1-8 health gating | FIXED | New `app/api/health_checks.py`: `check_dependencies()` probes Redis (ping), Postgres (`SELECT 1`), Appwrite (`get_bucket`); `ensure_core_dependencies()` raises at startup unless all are healthy. Lifespan calls it after `init_db()` and logs one line per dependency (redacted). `/health` returns per-dependency status (`healthy`/`degraded`, always 200 — liveness) and new `/ready` returns 200 only when all are up, else 503. `RUN_EMBEDDED_WORKER` default is now one shared helper (`_embedded_worker_enabled()`, default `"true"`) used by both lifespan and `/health`. |
| SSE backend (P1-1, P2-11) | FIXED | OpenAPI: SSE endpoints now advertise `text/event-stream` only (route `responses` + a custom `app.openapi` hook in `app.py`, because FastAPI merges the generated `application/json` 200 response otherwise). Emission: `crawl.progress` on each page persisted, `finding.available` per new finding (see root-cause section). All `append_crawl_event` call sites with a Redis client in scope now pass `redis=redis`. |
| P1-2 telemetry/DLQ keys | FIXED | Canonical naming kept: `total_dropped`, `dropped_reasons`, `recent_events`, `total_failed_tasks`, `items`. Added the frontend-expected aliases with identical values: telemetry gains `total_dropped_links`, `reason_counts`, `reasons`, `events`, `count`, `total`; DLQ gains `count`, `total`. |
| P1-3 404 vs 500 | FIXED | `inspection.py::_crawl` and `page_metadata` now use `scalar_one_or_none()` + 404; every inspection handler (`paths`, `contacts`, `search`, `page_links`, `failures`, `statistics`, `artifacts`, `page_metadata`) returns 404 for an unknown crawl, as do `findings` list and `pages` list (both previously returned 200-empty). `ErrorResponse` (RFC 7807) is now the global exception handler in `app.py` (HTTPException, validation errors, `NoResultFound` → 404, generic → 500). Dict details (e.g. `{"code": ...}` 422s) are preserved verbatim under `detail` for existing clients, with the code also in `errors`. |
| P1-4 PEL janitor | FIXED (recovery path) | `app.py` now starts `run_multitenant_janitor_manager()` from the lifespan when the embedded worker is enabled; it attaches `janitor_loop()` per active crawl (pruning finished tasks, re-discovering every 60 s). The 4 stale `running` rows (Aug/Sep 2026) were **not** touched — they need John's decision (cancel vs re-run vs leave). Note: the janitor alone will not finish them; their Redis streams/PEL state is months old and `evaluate_crawl_completion` returns False without live streams, so they stay `running` until John decides. |
| P1-5 token TTL | FIXED (code side) | Code + OpenAPI already said 3600; the stale `expires_in == 900` assertion in `tests/test_api_auth.py` now asserts 3600. Docs/README/`.env.example` untouched (docs agent owns them). |
| P1-6 finished vs completed | FIXED | `POST .../consolidate` now returns `current_status: "finished"`. Remaining `"completed"` strings in code are defensive reads tolerating legacy rows, or export-job statuses (a different domain where `completed`/`completed_with_errors` are legitimate). Frontend handles both spellings (`CrawlStatus` union includes both), so no frontend break is expected — verify in the console after deploy. |
| P2-1 duplicate create 200 | FIXED | Both dedup branches in `create_crawl` now set HTTP 200 with `is_duplicate=true`; a genuinely new crawl still returns 201. |
| P2-2/P2-3 contacts/search | FIXED | `contacts`: `unique=true` now dedupes for real (one row per kind+value with all source pages); `total` is the DB total in both modes; `emails`/`phones` are split by kind instead of duplicating `contacts`. `search`: `total` is the full match count before pagination. |
| P2-4 manual workflow path | FIXED | `orchestrator.py` accepts `--url` (alias for `--seed`) and `--depth` (int, passed to `publish_seed_url`); `--domain` is derived from the seed URL when omitted, so the workflow line `python -m app.orchestrator --url ... --crawl-id ... --depth ...` works as written. The workflow file itself needed no change. |
| P2-5 export route ordering | FIXED | Preview routes already precede `{export_id}` in definition order; added `_reject_reserved_export_id()` guards to `get_export`/`download_export`/`cancel_export` so the literal segment `previews` can never match `{export_id}` regardless of order. Regression test added. |
| P2-9 rate limiting | FIXED | New `app/api/rate_limit.py`: global per-IP fixed-window limit on `/api` routes, **600 requests / 60 s per IP**, reusing the login limiter's Redis Lua INCR+EXPIRE pattern; 429 carries `Retry-After`. Login keeps its own stricter 10/min fail-closed limiter and is excluded here. Redis failure fails **open** (request allowed, warning logged) so a dead Redis cannot take the API down; `/health` already reports it. Console polling/SSE traffic is far below 600/min. |
| L2 OpenAPI count | REPORTED | True count after these changes: **42 paths** (39 under `/api` + `/`, `/health`, `/ready`). Live `main` had 41; the draft's 44 was an over-count. |
| L5/C-4 page_links empty | FIXED (write path) | Root cause found: `spider.py::parse()` built `discovered_links` but never attached it to the yielded item, so `on_scraped_item` always published `discovered_links: []` and `persistence_worker` wrote zero `PageLink` rows. Fix: `extraction["discovered_links"] = discovered_links` before yield. The endpoint itself was correct. |
| P3-6 backend dead code | FIXED | `ErrorResponse` wired (see P1-3); unused imports removed (`Query` in `events.py`; `DeadLetterTask, DroppedTelemetry, PageContact` in `crawls.py`); throwaway `select(Page)` in `delete_crawl` removed; `scripts/check_appwrite_markdowns.py` rewritten to actually verify Appwrite markdowns (distinct `markdown_file_id`s from `pages` vs bucket, `--crawl-id` flag, no hardcoded alias); `retry-failed` now drains the Redis DLQ stream (XRANGE + XADD + XDEL) in addition to Postgres DLQ rows. |
| L3 9.8 s wrong-password login | NOT CHANGED (reported) | Measured locally: scrypt `N=2**14, r=8, p=1, dklen=64` costs ~0.067 s per hash on this VM — it cannot explain 9.8 s by itself. The likely contributors are the Redis rate-limit round-trip and/or a cold/throttled free-tier Render instance, not the scrypt cost. No auth parameter was changed (weakening it silently would be wrong); if login latency is still ~10 s after deploy, profile the login path (rate-limit Redis call vs password verify) before touching the cost. |
| P3-1 CORS | NOT CHANGED | Per task: CORS config left as is (docs/John decision). |

## Decisions recorded

- **SSE direction:** emit the events the frontend already handles (`crawl.progress`,
  `finding.available`), per the documented contract — not remove the handlers.
- **Telemetry/DLQ naming:** backend names stay canonical; frontend-expected
  aliases are added alongside with identical values.
- **Terminal crawl status:** `"finished"` everywhere (DB spelling); `"completed"`
  appears only in defensive reads and export-job statuses.
- **Rate limit:** 600 req / 60 s per IP, fail-open on Redis error, login excluded.
- **Health vs readiness:** `/health` is liveness (always 200, `healthy`/`degraded`
  + per-dependency detail); `/ready` is the fail-closed gate (503 when any
  dependency is down). Startup refuses to boot with any core dependency down.
- **Delete purge:** refcounted, best-effort per blob; shared blobs retained,
  failures logged and counted, never hidden.
- **Migration 2** (`add_page_html_file_id`, `app/db/migrations.py`): adds
  `pages.html_file_id` when missing and backfills it from
  `metadata ->> 'html_file_id'`. Runs via the existing `init_db()` →
  `run_migrations()` path on next boot. Fresh DBs get the column from the
  baseline `create_all` (model updated).

## Changed files (28, all on `phase-2-fixes-backend`)

- `app/api/app.py` — lifespan gate, janitor manager, /health + /ready, RFC 7807 handlers, rate-limit middleware, shared `RUN_EMBEDDED_WORKER` default, SSE OpenAPI hook
- `app/api/health_checks.py` (new) — per-dependency probes + startup gate
- `app/api/rate_limit.py` (new) — global rate limit middleware
- `app/api/routes/control.py` — "finished", Redis DLQ drain, Redis wakeups
- `app/api/routes/crawls.py` — duplicate 200, delete purge w/ refcount, Redis wakeups, unused imports removed
- `app/api/routes/events.py` — SSE OpenAPI responses, unused `Query` import removed
- `app/api/routes/exports.py` — fail export without archive, `previews` guard, SSE OpenAPI
- `app/api/routes/findings.py` — unknown-crawl 404, Redis wakeup on status change
- `app/api/routes/inspection.py` — 404s, contacts/search totals, `html_file_id` column reads
- `app/api/routes/pages.py` — unknown-crawl 404 on list
- `app/api/routes/status.py` — Redis wakeup on auto-consolidation
- `app/api/routes/telemetry.py` — alias fields populated
- `app/api/schemas.py` — telemetry/DLQ alias fields
- `app/consolidation.py` — `redis` param, `crawl.status_changed` + `crawl.completed`
- `app/db/migrations.py` — migration 2 `add_page_html_file_id`
- `app/main.py` — redacted Redis URL log
- `app/models/schema.py` — `Page.html_file_id`
- `app/orchestrator.py` — `--url`/`--depth` aliases, domain derivation, Redis wakeups
- `app/persistence_support.py` — `crawl.progress` + `finding.available`, Redis wakeups, Redis to consolidation
- `app/persistence_worker.py` — fail-loud uploads, `html_file_id` column, finding IDs returned
- `app/redis_client.py` — `redacted_redis_url()`
- `app/spider.py` — attach `discovered_links` to yielded item
- `app/storage/appwrite_client.py` — loud unconfigured-upload logs, `is_configured`, `ping`, `delete_file`, `file_exists`
- `scripts/check_appwrite_markdowns.py` — rewritten to verify Appwrite markdowns
- `tests/test_api.py` — health fixture + degraded/ready test, duplicate-200, mock updates
- `tests/test_api_auth.py` — `expires_in` 900 → 3600
- `tests/test_consolidation.py` — mock updated for the second completion event
- `tests/test_phase2_fixes.py` (new) — 32 regression tests

## Still needs John / a live-browser check

- **Deploy + verify live:** fresh crawl end-to-end (create → progress frames in
  the console → finished), then confirm the console now leaves Queued.
  The SSE RECONNECTING symptom itself needs a live-browser stream check.
- **The 4 stale `running` crawls** (Aug/Sep 2026): John's decision (cancel /
  re-run / leave). The janitor will not finish them on its own.
- **`/ready` + Render:** confirm Render's health checks still pass (they hit
  `/`/`/health`, which stay 200). Note: with the startup gate, a deploy
  where Appwrite is unreachable will now fail boot instead of serving —
  intended, but watch the first deploy.
- **Appwrite `ping` permission:** the readiness check calls
  `Storage.get_bucket`; if the deployed API key lacks bucket-read scope the
  gate will fail boot even though uploads work — verify on first deploy.
- **Console verification:** `finished` spelling (frontend handles both, but
  confirm in the console), telemetry/DLQ KPI cards now populated, contacts/
  search totals, export preview routes.
- **Migration 2 on the live DB:** runs automatically at next boot via
  `init_db()`; verify `pages.html_file_id` exists afterwards.
- **No PR opened** — coordinator to open after verification.
