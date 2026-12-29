"""
tests/test_progress_display_fix.py
===================================
Regression tests for the crawl progress display bug (live 20 Dec 2026):
while a crawl was Running, the console showed "2 processed of 0
discovered" and "PROGRESS UNAVAILABLE" at 13%, even though processing was
advancing (finished at 6 processed, 35 findings).

Root cause: ``crawls.pages_discovered`` was never written by any code path,
so the REST status endpoint, ``get_crawl``, the SSE ``crawl.progress``
frames and the MCP ``get_audit_status`` tool (a REST proxy) all reported 0
while pages were being processed.

These tests pin the corrected behaviour:
- the status payload carries a live discovered count mid-crawl and signals
  whether that count is a final total (``discovery_complete``);
- discovery telemetry increments the durable count;
- consolidation finalises the total;
- MCP ``get_audit_status`` / ``get_audit_summary`` return the same live
  progress fields as the REST status path.
"""

from __future__ import annotations

import datetime
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from httpx import AsyncClient, MockTransport, Request, Response

from app.api.routes.status import get_crawl_status
from app.api.routes.summary import get_crawl_summary
from app.consolidation import consolidate_crawl
from app.crawl_progress import (
    elapsed_seconds,
    is_discovery_complete,
    live_pages_discovered,
)
from app.mcp.client import api_get_audit_status, api_get_audit_summary
from app.mcp.server import get_audit_status, get_audit_summary
from app.models.schema import Crawl
from app.persistence_support import persist_stream_message, process_telemetry_message
from app.redis_client import queued_key


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def fake_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


def _mock_session_with_results(results):
    """AsyncMock session whose execute() returns ``results`` in order."""
    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    session.execute.side_effect = list(results)
    return session


def _result(**scalars):
    """A mock DB result exposing scalar_one / scalar_one_or_none / all."""
    res = MagicMock()
    if "scalar_one" in scalars:
        res.scalar_one.return_value = scalars["scalar_one"]
    if "scalar_one_or_none" in scalars:
        res.scalar_one_or_none.return_value = scalars["scalar_one_or_none"]
    if "all" in scalars:
        res.all.return_value = scalars["all"]
    return res


def _inventory_result(rows=()):
    """Mock result for the inventory_counts() aggregate (N5).

    ``GET .../status`` and ``GET .../summary`` run one extra aggregate
    after their other queries; ``consolidate_crawl`` runs it after the
    dropped-telemetry count. Tests that mock session.execute with a fixed
    sequence must include this result in the right position.
    """
    return _result(all=list(rows))


def _running_crawl(**overrides):
    now = datetime.datetime.now(datetime.UTC)
    kwargs = {
        "id": uuid.uuid4(),
        "target_url": "https://example.com/",
        "target_domain": "example.com",
        "status": "running",
        "started_at": now - datetime.timedelta(seconds=60),
        "finished_at": None,
        "worker_count": 2,
        "pages_discovered": 0,
        "pages_processed": 2,
        "pages_failed": 0,
        "config": {"crawl_id": "test-crawl-01", "max_pages": 15},
        "error": None,
    }
    kwargs.update(overrides)
    return Crawl(**kwargs)


# ---------------------------------------------------------------------------
# app/crawl_progress.py helpers
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_live_discovered_is_max_of_db_and_redis_ledger(fake_redis):
    crawl_id = "test-crawl-01"
    await fake_redis.sadd(queued_key(crawl_id), *[f"fp-{i}" for i in range(6)])
    # Redis ledger (6) is ahead of the durable count (4): live wins.
    assert await live_pages_discovered(fake_redis, crawl_id, 4) == 6
    # Durable count ahead (ledger flushed): durable wins, never 0.
    await fake_redis.delete(queued_key(crawl_id))
    assert await live_pages_discovered(fake_redis, crawl_id, 6) == 6


@pytest.mark.asyncio
async def test_live_discovered_falls_back_to_db_on_redis_error():
    broken_redis = AsyncMock()
    broken_redis.scard.side_effect = RuntimeError("redis down")
    assert await live_pages_discovered(broken_redis, "test-crawl-01", 5) == 5
    assert await live_pages_discovered(None, "test-crawl-01", 5) == 5


def test_discovery_complete_signals_total_known():
    assert is_discovery_complete("running") is False
    assert is_discovery_complete("queued") is False
    assert is_discovery_complete("consolidating") is False
    # Workers drained: no more URLs can be discovered, even pre-consolidation.
    assert is_discovery_complete("running", workers_done=True) is True
    for terminal in ("finished", "completed", "failed", "cancelled"):
        assert is_discovery_complete(terminal) is True


def test_elapsed_seconds_uses_finished_at_when_terminal():
    start = datetime.datetime(2026, 12, 20, 15, 17, 13, tzinfo=datetime.UTC)
    end = datetime.datetime(2026, 12, 20, 15, 19, 15, tzinfo=datetime.UTC)
    assert elapsed_seconds(start, end) == 122.0
    assert elapsed_seconds(None) == 0.0
    assert elapsed_seconds(start) > 0.0


# ---------------------------------------------------------------------------
# GET /api/crawls/{id}/status — the live-bug scenario
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_status_mid_crawl_reports_live_discovered_not_zero(fake_redis):
    """The exact live failure: 2 processed, DB discovered stuck at 0."""
    crawl_id = "test-crawl-01"
    # Spider discovery ledger: seed + 5 newly discovered URLs.
    await fake_redis.sadd(queued_key(crawl_id), *[f"fp-{i}" for i in range(6)])

    crawl = _running_crawl()
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=crawl),
            _result(scalar_one=35),  # findings count
            _inventory_result([("processed", None, 2)]),
        ]
    )

    data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)

    assert data.status == "running"
    assert data.pages_processed == 2
    # The bug: this was 0. The ledger says 6 discovered so far.
    assert data.pages_discovered == 6
    assert data.pages_failed == 0
    assert data.findings_count == 35
    assert data.discovery_complete is False
    assert data.elapsed_seconds >= 60.0
    assert data.next_recommended_action == "wait"
    # Progress stays max_pages-based (2/15 = 0.13), not processed/discovered.
    assert data.progress == 0.13


@pytest.mark.asyncio
async def test_status_discovery_complete_once_workers_drained(fake_redis):
    crawl_id = "test-crawl-01"
    await fake_redis.sadd(queued_key(crawl_id), *[f"fp-{i}" for i in range(6)])
    await fake_redis.set(f"crawl:{crawl_id}:control:workers_done", "1")

    # pages_processed=0 so the auto-consolidation fail-safe does not fire
    # here (it requires processed > 0); discovery_complete must still be
    # True from the workers-drained flag alone.
    crawl = _running_crawl(pages_processed=0)
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=crawl),
            _result(scalar_one=35),
            _inventory_result([("processed", None, 0)]),
        ]
    )

    data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)
    assert data.pages_discovered == 6
    assert data.discovery_complete is True


@pytest.mark.asyncio
async def test_status_finished_crawl_reports_final_total(fake_redis):
    crawl_id = "test-crawl-01"
    crawl = _running_crawl(
        status="finished",
        pages_processed=6,
        pages_discovered=6,
        finished_at=datetime.datetime.now(datetime.UTC),
        config={
            "crawl_id": "test-crawl-01",
            "max_pages": 15,
            "consolidation": {"pages_processed": 6},
        },
    )
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=crawl),
            _result(scalar_one=35),
            _inventory_result([("processed", None, 6)]),
        ]
    )

    data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)
    assert data.status == "finished"
    assert data.pages_discovered == 6
    assert data.pages_processed == 6
    assert data.discovery_complete is True
    assert data.progress == 1.0
    assert data.next_recommended_action == "retrieve"


@pytest.mark.asyncio
async def test_status_durable_count_survives_flushed_redis_ledger(fake_redis):
    """Redis ledger gone (flushed/expired) must not reset discovered to 0."""
    crawl = _running_crawl(pages_discovered=6, pages_processed=2)
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=crawl),
            _result(scalar_one=10),
            _inventory_result([("processed", None, 2)]),
        ]
    )

    data = await get_crawl_status("test-crawl-01", db=session, redis=fake_redis)
    assert data.pages_discovered == 6
    assert data.discovery_complete is False


# ---------------------------------------------------------------------------
# Persistence: discovery telemetry increments the durable count
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_telemetry_url_discovered_increments_pages_discovered():
    session = AsyncMock()
    session.add = MagicMock()
    # ensure_crawl_record finds the existing crawl row; upsert + update run.
    session.execute.return_value = MagicMock()

    await process_telemetry_message(
        session,
        "test-crawl-01",
        {
            "source_url": "https://example.com/",
            "target_url": "https://example.com/about",
            "drop_reason": "URL_DISCOVERED",
            "inventory_status": "queued",
        },
    )

    update_statements = [
        str(call.args[0])
        for call in session.execute.call_args_list
        if "pages_discovered" in str(call.args[0])
        and "UPDATE" in str(call.args[0]).upper()
    ]
    assert len(update_statements) == 1


@pytest.mark.asyncio
async def test_telemetry_excluded_link_does_not_increment_discovered():
    session = AsyncMock()
    session.add = MagicMock()
    session.execute.return_value = MagicMock()

    await process_telemetry_message(
        session,
        "test-crawl-01",
        {
            "source_url": "https://example.com/",
            "target_url": "https://example.com/private",
            "drop_reason": "URL_PATTERN_EXCLUDED",
            "pattern_reason": "excluded by pattern",
            "inventory_status": "excluded",
        },
    )

    # No UPDATE may touch pages_discovered for an excluded link (the
    # ensure_crawl_record SELECT legitimately lists the column).
    assert not any(
        "pages_discovered" in str(call.args[0])
        and "UPDATE" in str(call.args[0]).upper()
        for call in session.execute.call_args_list
    )


# ---------------------------------------------------------------------------
# SSE crawl.progress frames carry the live count
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_crawl_progress_frame_carries_live_discovered(fake_redis):
    crawl_id = "test-crawl-01"
    await fake_redis.sadd(queued_key(crawl_id), *[f"fp-{i}" for i in range(6)])

    crawl = _running_crawl()
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none="msg-1"),  # claim_stream_message
            _result(scalar_one_or_none=crawl),  # crawl row for progress metrics
        ]
    )

    emitted = []

    async def _capture_event(*args, **kwargs):
        emitted.append((args[2], args[3]))

    result_processor = AsyncMock(return_value=[])

    with patch(
        "app.persistence_support.append_crawl_event", new=_capture_event
    ):
        await persist_stream_message(
            session,
            crawl_id,
            "crawl:test-crawl-01:stream:audit_results",
            "msg-1",
            {"url": "https://example.com/about"},
            "crawl:test-crawl-01:stream:audit_results",
            "crawl:test-crawl-01:stream:dropped_telemetry",
            "crawl:test-crawl-01:stream:dlq",
            result_processor,
            AsyncMock(),
            AsyncMock(),
            redis=fake_redis,
        )

    progress_frames = [p for name, p in emitted if name == "crawl.progress"]
    assert len(progress_frames) == 1
    frame = progress_frames[0]
    assert frame["pages_discovered"] == 6
    assert frame["pages_processed"] == 2
    assert frame["discovery_complete"] is False
    assert frame["latest_url"] == "https://example.com/about"


# ---------------------------------------------------------------------------
# Consolidation finalises the discovered total
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consolidation_finalises_pages_discovered(fake_redis):
    crawl_id = "test-crawl-01"
    crawl_uuid = uuid.uuid4()
    # Ledger ahead of both the stored count (5) and pages processed (6).
    await fake_redis.sadd(queued_key(crawl_id), *[f"fp-{i}" for i in range(7)])

    crawl = _running_crawl(id=crawl_uuid, pages_discovered=5)
    session = _mock_session_with_results(
        [
            _result(scalar_one=6),  # pages processed
            _result(scalar_one=1),  # pages failed
            _result(scalar_one=2),  # telemetry dropped
            _result(scalar_one=0),  # pages with unembedded chunks
            _inventory_result([("processed", None, 6)]),  # inventory (N5)
            _result(all=[]),  # contacts rollup
            _result(all=[]),  # pages data
            _result(all=[]),  # anchor links
            _result(scalar_one_or_none=crawl),  # crawl row (stored discovered 5)
            MagicMock(),  # UPDATE crawl
            _result(scalar_one_or_none=101),  # status_changed insert
            MagicMock(),  # pg_notify
            _result(scalar_one_or_none=102),  # completed insert
            MagicMock(),  # pg_notify
        ]
    )

    report = await consolidate_crawl(
        session, crawl_uuid, crawl_id, redis=fake_redis
    )

    assert report["pages_discovered"] == 7
    assert report["pages_processed"] == 6
    update_calls = [
        call.args[0]
        for call in session.execute.call_args_list
        if "pages_discovered" in str(call.args[0])
        and "UPDATE" in str(call.args[0]).upper()
    ]
    assert len(update_calls) == 1


# ---------------------------------------------------------------------------
# MCP: get_audit_status / get_audit_summary return live progress
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_mcp_get_audit_status_returns_live_progress_fields():
    live_status = {
        "crawl_id": "test-crawl-123",
        "status": "running",
        "progress": 0.13,
        "pages_discovered": 6,
        "pages_processed": 2,
        "pages_failed": 0,
        "findings_count": 4,
        "discovery_complete": False,
        "elapsed_seconds": 61.5,
        "next_recommended_action": "wait",
    }
    with patch(
        "app.mcp.server.api_get_audit_status", new_callable=AsyncMock
    ) as mock_fn:
        mock_fn.return_value = live_status
        res = await get_audit_status("test-crawl-123")
        assert res["pages_discovered"] == 6
        assert res["pages_processed"] == 2
        assert res["pages_failed"] == 0
        assert res["findings_count"] == 4
        assert res["discovery_complete"] is False
        assert res["elapsed_seconds"] == 61.5
        mock_fn.assert_called_once_with(crawl_id="test-crawl-123")


@pytest.mark.asyncio
async def test_mcp_client_status_returns_rest_live_fields_unchanged():
    """api_get_audit_status must pass the REST /status body through verbatim."""

    async def _handler(request: Request) -> Response:
        assert request.url.path == "/api/crawls/test-crawl-123/status"
        return Response(
            200,
            json={
                "crawl_id": "test-crawl-123",
                "status": "running",
                "progress": 0.13,
                "pages_discovered": 6,
                "pages_processed": 2,
                "pages_failed": 0,
                "findings_count": 4,
                "discovery_complete": False,
                "elapsed_seconds": 61.5,
                "next_recommended_action": "wait",
            },
        )

    transport = MockTransport(_handler)
    with patch("app.mcp.client.get_api_client") as mock_client_fn:
        mock_client_fn.return_value = AsyncClient(
            transport=transport, base_url="http://test"
        )
        res = await api_get_audit_status("test-crawl-123")
    assert res["pages_discovered"] == 6
    assert res["discovery_complete"] is False
    assert res["elapsed_seconds"] == 61.5


@pytest.mark.asyncio
async def test_mcp_get_audit_summary_returns_live_progress_fields():
    live_summary = {
        "crawl_id": "test-crawl-123",
        "target_url": "https://example.com",
        "status": "running",
        "pages_total": 2,
        "pages_with_issues": 1,
        "finding_counts_by_category": {
            "seo": 3,
            "security": 1,
            "performance": 0,
            "accessibility": 0,
        },
        "finding_counts_by_severity": {"critical": 1, "warning": 2, "info": 1},
        "top_findings": [],
        "pages_discovered": 6,
        "pages_processed": 2,
        "pages_failed": 0,
        "findings_count": 4,
        "discovery_complete": False,
        "elapsed_seconds": 61.5,
    }
    with patch(
        "app.mcp.server.api_get_audit_summary", new_callable=AsyncMock
    ) as mock_fn:
        mock_fn.return_value = live_summary
        res = await get_audit_summary("test-crawl-123")
        assert res["pages_discovered"] == 6
        assert res["pages_processed"] == 2
        assert res["findings_count"] == 4
        assert res["discovery_complete"] is False
        assert res["elapsed_seconds"] == 61.5
        mock_fn.assert_called_once_with(crawl_id="test-crawl-123")


@pytest.mark.asyncio
async def test_mcp_client_summary_returns_rest_live_fields_unchanged():
    async def _handler(request: Request) -> Response:
        assert request.url.path == "/api/crawls/test-crawl-123/summary"
        return Response(
            200,
            json={
                "crawl_id": "test-crawl-123",
                "target_url": "https://example.com",
                "status": "running",
                "pages_total": 2,
                "pages_with_issues": 1,
                "finding_counts_by_category": {"seo": 3},
                "finding_counts_by_severity": {"critical": 1},
                "top_findings": [],
                "pages_discovered": 6,
                "pages_processed": 2,
                "pages_failed": 0,
                "findings_count": 4,
                "discovery_complete": False,
                "elapsed_seconds": 61.5,
            },
        )

    transport = MockTransport(_handler)
    with patch("app.mcp.client.get_api_client") as mock_client_fn:
        mock_client_fn.return_value = AsyncClient(
            transport=transport, base_url="http://test"
        )
        res = await api_get_audit_summary("test-crawl-123")
    assert res["pages_discovered"] == 6
    assert res["findings_count"] == 4
    assert res["discovery_complete"] is False


# ---------------------------------------------------------------------------
# Summary route: live progress from the same corrected source
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_summary_route_reports_live_progress_mid_crawl(fake_redis):
    crawl_id = "test-crawl-01"
    await fake_redis.sadd(queued_key(crawl_id), *[f"fp-{i}" for i in range(6)])

    crawl = _running_crawl(pages_discovered=0, pages_processed=2)
    cat_res = _result(all=[("seo", 3), ("security", 1)])
    sev_res = _result(all=[("critical", 1), ("warning", 3)])
    top_res = MagicMock()
    top_res.scalars.return_value.all.return_value = []
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=crawl),  # crawl row
            _result(scalar_one=2),  # pages total
            _result(scalar_one=1),  # pages with issues
            cat_res,  # category counts query
            sev_res,  # severity counts query
            top_res,  # top findings query
            _inventory_result([("processed", None, 2)]),  # inventory (N5)
        ]
    )

    data = await get_crawl_summary(crawl_id, db=session, redis=fake_redis)

    assert data.status == "running"
    assert data.pages_discovered == 6
    assert data.pages_processed == 2
    assert data.findings_count == 4
    assert data.discovery_complete is False
    assert data.elapsed_seconds >= 60.0
