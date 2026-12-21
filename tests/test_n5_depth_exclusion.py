"""
tests/test_n5_depth_exclusion.py
================================
Regression tests for N5: over-depth links silently left queued forever
(live 20 Dec 2026, crawl ce7f34b3-63ea-5f64-85af-a59baf727457, www.zibeh.ng).

Root cause: the spider enqueued depth-3 links and wrote queued inventory
rows, but the worker's Gate 2 dropped them with no telemetry and no
inventory update, so 45 ``/apply?course=<slug>`` URLs stayed ``queued``
on a finished crawl (117 discovered, 70 processed, 2 failed, 45 never
processed). The same silent-leave-queued shape also existed in the
worker's Gate 3 (global page budget) and Gate 5 (per-process page cap):
Gate 3 dropped without a record, and Gate 5 re-queued the task and broke
out of the worker loop. If every worker had hit the cap, the re-queued
task was never picked up again, yet ``workers_done`` was still set, so
the drain gate could never hold and the whole crawl stalled in running.

These tests pin the fix:

- spider Gate 4.5: a link deeper than MAX_DEPTH is excluded at discovery
  (telemetry ``MAX_DEPTH_REACHED`` + ``inventory_status`` excluded), never
  enqueued; a URL already queued at an in-limit depth is never marked
  excluded by a later over-depth sighting (ledger dedup runs first);
- worker Gates 2/3/5: a dropped task emits a telemetry event that the
  persistence worker turns into an excluded inventory row (never silent);
  Gate 5 no longer re-queues;
- ``process_telemetry_message`` records a ``MAX_DEPTH_REACHED`` event as
  an excluded inventory row and does not touch the discovered counter;
- ``inventory_values`` stamps ``processed_at`` for excluded rows, and
  ``inventory_counts`` aggregates processed / failed / excluded (by
  reason) / still queued;
- ``GET .../status`` returns that accounting;
- migration 4 reconciles exactly the proven stale rows (predicate guards).
"""

from __future__ import annotations

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from sqlalchemy.dialects import postgresql

from app.api.routes.status import get_crawl_status
from app.db.migrations import _reconcile_n5_depth_dropped_inventory
from app.inventory import inventory_counts, inventory_values
from app.main import worker_loop
from app.models.schema import Crawl, DroppedTelemetry
from app.persistence_support import process_telemetry_message
from app.redis_client import consumer_group_name, tasks_key, telemetry_key
from app.spider import AuditSpider


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def fake_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


def _mock_result(*, scalar_one=None, all_rows=None, scalar_one_or_none=None):
    result = MagicMock()
    if scalar_one is not None:
        result.scalar_one.return_value = scalar_one
    if all_rows is not None:
        result.all.return_value = all_rows
    if scalar_one_or_none is not None:
        result.scalar_one_or_none.return_value = scalar_one_or_none
    return result


async def _seed_task(redis, crawl_id, *, url, depth):
    await redis.xadd(
        tasks_key(crawl_id),
        {
            "schema_version": "1",
            "crawl_id": crawl_id,
            "url": url,
            "depth": str(depth),
            "retry_count": "0",
            "throttle_count": "0",
            "domain": "example.com",
            "published_at": "2026-12-21T00:00:00+00:00",
        },
    )


async def _telemetry_drops(redis, crawl_id):
    entries = await redis.xrange(telemetry_key(crawl_id))
    return [fields for _, fields in entries]


class _StubSelector:
    def __init__(self, values):
        self._values = values

    def getall(self):
        return self._values


class _StubResponse:
    """Minimal stand-in for a scrapling Response for the link scan."""

    def __init__(self, url, hrefs):
        self.url = url
        self.status = 200
        self.headers = {}
        self.body = b""
        self.text = ""
        self.page = None
        self._hrefs = hrefs

    def css(self, query):
        assert query == "a::attr(href)"
        return _StubSelector(self._hrefs)


async def _run_parse(spider, response):
    async for _ in spider.parse(response):
        pass


# ---------------------------------------------------------------------------
# 1. Spider Gate 4.5 (primary fix)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_spider_excludes_over_depth_links_at_discovery(fake_redis):
    """Depth-3 links from a depth-2 page are excluded, never enqueued."""
    spider = AuditSpider(
        redis_client=fake_redis,
        crawl_id="test-n5",
        task_depth=2,
        task_domain="example.com",
    )
    spider._explore_rendered_page = AsyncMock(return_value=None)
    response = _StubResponse(
        "https://example.com/courses/diploma-in-it",
        ["/apply?course=diploma-in-it", "/courses/other-course"],
    )
    with (
        patch("app.spider.run_triple_threat", return_value={"raw_markdown": "# Hi"}),
        patch("app.spider.compile_full_audit", return_value={}),
    ):
        await _run_parse(spider, response)

    # No task was enqueued for either link.
    assert await fake_redis.xlen(tasks_key("test-n5")) == 0
    # Both links were recorded as depth exclusions, not discoveries.
    drops = await _telemetry_drops(fake_redis, "test-n5")
    assert len(drops) == 2
    assert all(d["drop_reason"] == "MAX_DEPTH_REACHED" for d in drops)
    assert all(d["inventory_status"] == "excluded" for d in drops)
    assert {d["target_url"] for d in drops} == {
        "https://example.com/apply?course=diploma-in-it",
        "https://example.com/courses/other-course",
    }
    # The ledger still holds both fingerprints, so discovered counts keep
    # counting every link found (processed + failed + excluded + queued
    # still sums to discovered).
    assert await fake_redis.scard("crawl:test-n5:set:queued_fingerprints") == 2


@pytest.mark.asyncio
async def test_spider_queues_in_limit_links_unchanged(fake_redis):
    """Depth-2 links from a depth-1 page are queued exactly as before."""
    spider = AuditSpider(
        redis_client=fake_redis,
        crawl_id="test-n5",
        task_depth=1,
        task_domain="example.com",
    )
    spider._explore_rendered_page = AsyncMock(return_value=None)
    response = _StubResponse(
        "https://example.com/courses",
        ["/courses/diploma-in-it", "/apply?course=diploma-in-it"],
    )
    with (
        patch("app.spider.run_triple_threat", return_value={"raw_markdown": "# Hi"}),
        patch("app.spider.compile_full_audit", return_value={}),
    ):
        await _run_parse(spider, response)

    tasks = await fake_redis.xrange(tasks_key("test-n5"))
    assert len(tasks) == 2
    assert all(fields["depth"] == "2" for _, fields in tasks)
    drops = await _telemetry_drops(fake_redis, "test-n5")
    assert all(d["drop_reason"] == "URL_DISCOVERED" for d in drops)
    assert not any(d["drop_reason"] == "MAX_DEPTH_REACHED" for d in drops)


@pytest.mark.asyncio
async def test_spider_never_marks_already_queued_url_excluded(fake_redis):
    """A URL queued at an in-limit depth is not excluded by a later
    over-depth sighting of the same URL (ledger dedup runs first)."""
    from app.redis_client import queued_key
    from app.utils.utilities import get_fingerprint

    url = "https://example.com/apply?course=diploma-in-it"
    await fake_redis.sadd(queued_key("test-n5"), get_fingerprint(url))
    spider = AuditSpider(
        redis_client=fake_redis,
        crawl_id="test-n5",
        task_depth=2,
        task_domain="example.com",
    )
    spider._explore_rendered_page = AsyncMock(return_value=None)
    response = _StubResponse(
        "https://example.com/courses/diploma-in-it",
        ["/apply?course=diploma-in-it"],
    )
    with (
        patch("app.spider.run_triple_threat", return_value={"raw_markdown": "# Hi"}),
        patch("app.spider.compile_full_audit", return_value={}),
    ):
        await _run_parse(spider, response)

    assert await fake_redis.xlen(tasks_key("test-n5")) == 0
    assert await _telemetry_drops(fake_redis, "test-n5") == []


# ---------------------------------------------------------------------------
# 2. Worker gates 2 / 3 / 5 (backstop + same-shape drops)
# ---------------------------------------------------------------------------


async def _create_group(redis, crawl_id):
    await redis.xgroup_create(
        tasks_key(crawl_id),
        consumer_group_name(crawl_id),
        id="0",
        mkstream=True,
    )


async def _run_worker_once(redis, crawl_id):
    """Run worker_loop until the queue drains (fast idle polls).

    Patches the domain-slot Lua and the budget ticket so the test does not
    depend on fakeredis Lua support; each test patches ``_run_spider``
    itself so it can assert whether the spider ran.
    """
    await _create_group(redis, crawl_id)
    with (
        patch("app.main._XREAD_BLOCK_MS", 50),
        patch("app.main.acquire_domain_slot", new=AsyncMock(return_value=True)),
        patch("app.main.release_domain_slot", new=AsyncMock()),
        patch("app.main.reserve_page_ticket", new=AsyncMock(return_value=1)),
    ):
        await asyncio.wait_for(
            worker_loop(
                worker_id="test-worker-0",
                redis=redis,
                crawl_id=crawl_id,
                auto_exit_on_drain=True,
            ),
            timeout=10.0,
        )


@pytest.mark.asyncio
async def test_worker_gate2_depth_drop_is_recorded_not_silent(fake_redis):
    """An over-depth task arriving at the worker emits a telemetry event."""
    crawl_id = "test-n5-gate2"
    await _seed_task(
        fake_redis, crawl_id, url="https://example.com/apply?course=x", depth=3,
    )
    with patch("app.main._run_spider", new=AsyncMock(return_value=1)) as spider_mock:
        await _run_worker_once(fake_redis, crawl_id)
    spider_mock.assert_not_called()

    drops = await _telemetry_drops(fake_redis, crawl_id)
    assert len(drops) == 1
    assert drops[0]["drop_reason"] == "MAX_DEPTH_REACHED"
    assert drops[0]["inventory_status"] == "excluded"
    assert drops[0]["target_url"] == "https://example.com/apply?course=x"
    # The message was acknowledged, not left pending.
    pending = await fake_redis.xpending(
        tasks_key(crawl_id), consumer_group_name(crawl_id)
    )
    assert pending["pending"] == 0


@pytest.mark.asyncio
async def test_worker_gate3_budget_drop_is_recorded_not_silent(fake_redis):
    """A task dropped by the global page budget emits a telemetry event."""
    crawl_id = "test-n5-gate3"
    await _seed_task(
        fake_redis, crawl_id, url="https://example.com/page", depth=0,
    )
    with (
        patch("app.main._run_spider", new=AsyncMock(return_value=1)) as spider_mock,
        patch("app.main.reserve_page_ticket", new=AsyncMock(return_value=0)),
        patch("app.main._XREAD_BLOCK_MS", 50),
        patch("app.main.acquire_domain_slot", new=AsyncMock(return_value=True)),
        patch("app.main.release_domain_slot", new=AsyncMock()),
    ):
        await _create_group(fake_redis, crawl_id)
        await asyncio.wait_for(
            worker_loop(
                worker_id="test-worker-0",
                redis=fake_redis,
                crawl_id=crawl_id,
                auto_exit_on_drain=True,
            ),
            timeout=10.0,
        )
    spider_mock.assert_not_called()

    drops = await _telemetry_drops(fake_redis, crawl_id)
    assert len(drops) == 1
    assert drops[0]["drop_reason"] == "MAX_PAGES_REACHED"
    assert drops[0]["inventory_status"] == "excluded"


@pytest.mark.asyncio
async def test_worker_gate5_cap_drop_does_not_requeue(fake_redis):
    """Hitting the per-run cap drops the task with telemetry instead of
    re-queueing it and breaking (a re-queue no live worker picks up
    strands the crawl in running forever)."""
    crawl_id = "test-n5-gate5"
    await _seed_task(
        fake_redis, crawl_id, url="https://example.com/page-1", depth=0,
    )
    await _seed_task(
        fake_redis, crawl_id, url="https://example.com/page-2", depth=0,
    )
    with (
        patch("app.main._run_spider", new=AsyncMock(return_value=1)) as spider_mock,
        patch("app.main.MAX_PAGES_PER_RUN", 1),
        patch("app.main._XREAD_BLOCK_MS", 50),
        patch("app.main.acquire_domain_slot", new=AsyncMock(return_value=True)),
        patch("app.main.release_domain_slot", new=AsyncMock()),
        patch("app.main.reserve_page_ticket", new=AsyncMock(return_value=1)),
    ):
        await _create_group(fake_redis, crawl_id)
        await asyncio.wait_for(
            worker_loop(
                worker_id="test-worker-0",
                redis=fake_redis,
                crawl_id=crawl_id,
                auto_exit_on_drain=True,
            ),
            timeout=10.0,
        )

    # Only the first page ran through the spider; the second hit the cap.
    assert spider_mock.call_count == 1
    drops = await _telemetry_drops(fake_redis, crawl_id)
    assert len(drops) == 1
    assert drops[0]["drop_reason"] == "MAX_PAGES_PER_RUN_REACHED"
    assert drops[0]["inventory_status"] == "excluded"
    assert drops[0]["target_url"] == "https://example.com/page-2"
    # No re-queued task: the stream still holds only the two originals.
    assert await fake_redis.xlen(tasks_key(crawl_id)) == 2


# ---------------------------------------------------------------------------
# 3. Persistence half: telemetry -> excluded inventory row
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_depth_telemetry_marks_inventory_excluded():
    """A MAX_DEPTH_REACHED event upserts the row as excluded with the
    reason, and does not touch the discovered counter."""
    session = AsyncMock()
    session.add = MagicMock()
    # The select in ensure_crawl_record must return a plain MagicMock result:
    # a bare AsyncMock would hand back an AsyncMock whose
    # scalar_one_or_none() call returns an un-awaited coroutine.
    session.execute.return_value = _mock_result(scalar_one_or_none=MagicMock())
    crawl_uuid = uuid.uuid4()
    await process_telemetry_message(
        session,
        str(crawl_uuid),
        {
            "target_url": "https://example.com/apply?course=x",
            "drop_reason": "MAX_DEPTH_REACHED",
            "inventory_status": "excluded",
        },
    )

    # One upsert into url_inventory: inspect the bound parameters (the
    # statement also carries a JSONB dict, which literal_binds cannot
    # render, so the raw SQL text cannot be rendered with values inline).
    assert session.execute.call_count >= 1
    upsert_stmt = session.execute.await_args.args[0]
    compiled = upsert_stmt.compile(dialect=postgresql.dialect())
    assert "url_inventory" in str(compiled).lower()
    params = compiled.params
    assert params.get("processing_status") == "excluded"
    assert params.get("exclusion_reason") == "MAX_DEPTH_REACHED"
    assert params.get("discovery_status") == "excluded"
    # A DroppedTelemetry row was recorded with the same reason.
    added = [call.args[0] for call in session.add.call_args_list]
    dropped = [row for row in added if isinstance(row, DroppedTelemetry)]
    assert len(dropped) == 1
    assert dropped[0].drop_reason == "MAX_DEPTH_REACHED"


def test_inventory_values_stamps_processed_at_for_excluded():
    values = inventory_values(
        crawl_uuid=uuid.uuid4(),
        original_url="https://example.com/apply?course=x",
        discovery_status="excluded",
        processing_status="excluded",
        exclusion_reason="MAX_DEPTH_REACHED",
    )
    assert values["processed_at"] is not None
    assert values["exclusion_reason"] == "MAX_DEPTH_REACHED"


@pytest.mark.asyncio
async def test_inventory_counts_aggregates_accounting():
    """processed / failed / excluded (by reason) / still queued."""
    session = AsyncMock()
    session.execute.return_value = _mock_result(
        all_rows=[
            ("processed", None, 70),
            ("failed", None, 2),
            ("excluded", "MAX_DEPTH_REACHED", 45),
            ("queued", None, 0),
            ("processing", None, 3),
        ]
    )
    counts = await inventory_counts(session, crawl_uuid=uuid.uuid4())
    assert counts["processed"] == 70
    assert counts["failed"] == 2
    assert counts["excluded"] == 45
    assert counts["excluded_by_reason"] == {"MAX_DEPTH_REACHED": 45}
    # "processing" rows are still waiting too.
    assert counts["queued"] == 3


# ---------------------------------------------------------------------------
# 4. Status endpoint accounting
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_status_returns_excluded_and_queued_accounting():
    """GET .../status reports excluded (by reason) and still-queued counts
    from the inventory, so excluded URLs are never hidden in queued."""
    crawl_uuid = uuid.uuid4()
    crawl = Crawl(
        id=crawl_uuid,
        target_url="https://www.zibeh.ng/",
        target_domain="www.zibeh.ng",
        status="finished",
        config={"max_pages": 200},
        pages_discovered=117,
        pages_processed=70,
        pages_failed=2,
    )
    session = AsyncMock()
    session.execute.side_effect = [
        _mock_result(scalar_one_or_none=crawl),
        _mock_result(scalar_one=35),
        _mock_result(
            all_rows=[
                ("processed", None, 70),
                ("failed", None, 2),
                ("excluded", "MAX_DEPTH_REACHED", 45),
                ("queued", None, 0),
            ]
        ),
    ]
    redis = AsyncMock()
    redis.get.return_value = None
    redis.scard.return_value = 117

    response = await get_crawl_status("crawl-9fa9bf8d633a", db=session, redis=redis)

    assert response.status == "finished"
    assert response.pages_discovered == 117
    assert response.pages_processed == 70
    assert response.pages_failed == 2
    assert response.pages_excluded == 45
    assert response.excluded_by_reason == {"MAX_DEPTH_REACHED": 45}
    assert response.pages_queued == 0


# ---------------------------------------------------------------------------
# 5. Migration 4 predicate guards
# ---------------------------------------------------------------------------


def test_migration4_predicate_is_pinned_to_proven_rows():
    """The reconciliation UPDATE only touches finished crawls, /apply
    rows with no page row, on crawls configured with max_depth 2, and
    writes the excluded state with the depth reason."""
    connection = MagicMock()
    connection.execute.return_value = MagicMock(rowcount=45)

    _reconcile_n5_depth_dropped_inventory(connection)

    sql = str(connection.execute.call_args.args[0]).lower()
    assert "update public.url_inventory" in sql
    assert "processing_status = 'excluded'" in sql
    assert "discovery_status = 'excluded'" in sql
    assert "exclusion_reason = 'max_depth_reached'" in sql
    assert "processing_status = 'queued'" in sql
    assert "normalized_path = '/apply'" in sql
    assert "c.status = 'finished'" in sql
    assert "max_depth" in sql
    assert "not exists" in sql
    assert "public.pages" in sql
