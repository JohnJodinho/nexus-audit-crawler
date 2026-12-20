"""
app/crawl_progress.py
=====================
Single source of truth for live crawl progress numbers.

Root cause of the "2 processed of 0 discovered" display bug (live 20 Dec
2026): ``crawls.pages_discovered`` was never written by any code path. The
spider's discovery ledger lives only in Redis
(``crawl:{crawl_id}:set:queued_fingerprints`` — SADDed when the seed is
published and again for every newly discovered URL that passes the spider's
dedup gate), while the persistence worker wrote discovered links to
``page_links``/``url_inventory`` without ever aggregating a count into the
crawl row. The REST status endpoint, ``get_crawl``, the SSE
``crawl.progress`` frames and the MCP ``get_audit_status`` tool all read the
DB column, so they all reported 0 while pages were being processed.

The corrected source is therefore two-part, merged here:

1. Durable count — ``Crawl.pages_discovered`` in Postgres, maintained by the
   persistence worker: 1 for the seed at crawl creation, +1 for every
   ``URL_DISCOVERED`` telemetry message the spider emits per newly queued
   URL, and finalised by consolidation. This survives Redis loss/flush.
2. Live count — ``SCARD`` of the Redis discovery ledger, which is ahead of
   Postgres whenever discovery telemetry has not been persisted yet.

``live_pages_discovered`` returns the max of the two, so the number is real
and live mid-crawl and stays correct after Redis state disappears.

A true total cannot be known until discovery ends, so callers must also
report ``discovery_complete``: False while the crawl is still discovering
(``pages_discovered`` is a running count, not a total), True once no more
URLs can be discovered (terminal status, or the workers-drained flag set).
"""

from __future__ import annotations

import datetime
from typing import Optional

import redis.asyncio as aioredis

from app.redis_client import queued_key

#: Statuses after which no more URLs can be discovered.
TERMINAL_STATUSES = ("finished", "completed", "failed", "cancelled")


async def live_pages_discovered(
    redis: Optional[aioredis.Redis],
    crawl_id: str,
    db_discovered: Optional[int],
) -> int:
    """
    Return the number of URLs discovered so far for a crawl.

    The durable Postgres count is the floor; the Redis discovery ledger
    (``set:queued_fingerprints``) is the live count and may be ahead of
    Postgres while discovery telemetry is still being persisted. The max of
    the two is the freshest honest number. A Redis error (or a flushed /
    expired ledger) falls back to the durable count, never to 0.
    """
    discovered = int(db_discovered or 0)
    if redis is None:
        return discovered
    try:
        queued = await redis.scard(queued_key(crawl_id))
        if queued is not None:
            discovered = max(discovered, int(queued))
    except Exception:
        pass
    return discovered


def is_discovery_complete(status: Optional[str], workers_done: bool = False) -> bool:
    """
    Return True once the discovered total is final.

    Discovery ends when the crawl reaches a terminal status, or when the
    worker loop has drained (``workers_done`` flag) — the spider only
    discovers URLs while workers are running, so after the flag is set no
    new URL can appear even before consolidation runs.
    """
    return status in TERMINAL_STATUSES or bool(workers_done)


def elapsed_seconds(
    started_at: Optional[datetime.datetime],
    finished_at: Optional[datetime.datetime] = None,
) -> float:
    """
    Return seconds from ``started_at`` to ``finished_at`` (or now).

    Naive datetimes are treated as UTC, matching how the API stores them.
    Returns 0.0 when no start time is known.
    """
    if started_at is None:
        return 0.0
    start = started_at
    if start.tzinfo is None:
        start = start.replace(tzinfo=datetime.timezone.utc)
    end = finished_at or datetime.datetime.now(datetime.timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=datetime.timezone.utc)
    return max(0.0, (end - start).total_seconds())
