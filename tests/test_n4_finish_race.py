"""
tests/test_n4_finish_race.py
=============================
Regression tests for the N4 "Finished shown before all page/finding data
had arrived" bug (live 20 Dec 2026, crawl f37e70ca-7349-5dcd-9ce9-4b7767ffeb83).

Root cause: ``workers_done`` means the spider finished *producing*
results, not that the persistence worker finished *consuming* them — the
flag is set as soon as the task stream drains, while result messages are
still unread in the results stream. Three auto-consolidation triggers
(``GET .../status``, ``GET /api/crawls/{id}``, and the persistence loop's
``auto_consolidate_if_drained``) treated the flag as sufficient without
checking the persistence streams, so a routine status poll consolidated
the crawl after only 1 of 6 pages had landed. The persistence worker
then kept writing pages (each flipping the row back to ``running``),
and a third consolidation finalised the counts — a clean final row
hiding two premature finishes, visible only in the event log.

These tests pin the fix:

- one shared drain gate, ``crawl_fully_drained``: ``workers_done`` set
  AND task pending/lag 0 AND persistence groups pending/lag 0 AND unread
  lag 0 AND no processing locks (pending alone misses unread lag, which
  is what ``XPENDING``-only checks missed);
- no auto-consolidation while draining, via ``GET .../status`` and
  ``GET /api/crawls/{id}``;
- no resurrection of a terminal crawl by a late result message;
- manual ``POST /{id}/consolidate`` returns 409 while draining;
- ``consolidate_crawl`` never lowers the live ``pages_processed``
  counter with an at-that-instant Page-row count;
- end-to-end N4 regression: 1 page persisted + ``workers_done`` set +
  5 results unread -> no consolidation; drain the results -> exactly
  one finish, with the final counts.
"""

from __future__ import annotations

import datetime
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from fastapi import HTTPException

from app.api.routes.control import trigger_consolidation
from app.api.routes.crawls import get_crawl
from app.api.routes.status import get_crawl_status
from app.consolidation import consolidate_crawl
from app.models.schema import Crawl
from app.orchestrator import evaluate_crawl_completion
from app.persistence_support import auto_consolidate_if_drained, crawl_fully_drained
from app.persistence_worker import process_result_message
from app.redis_client import (
    consumer_group_name,
    dlq_key,
    persist_consumer_group_name,
    results_key,
    tasks_key,
    telemetry_key,
)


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

    ``GET .../status`` runs it after the findings count; ``consolidate_crawl``
    runs it after the dropped-telemetry count. Tests that mock
    session.execute with a fixed sequence must include it in position.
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
        "pages_discovered": 7,
        "pages_processed": 1,
        "pages_failed": 0,
        "config": {"crawl_id": "test-crawl-01", "max_pages": 15},
        "error": None,
    }
    # consolidated_report is a read-only property derived from
    # config["consolidation"]; pass it via the config dict.
    report = overrides.pop("consolidated_report", None)
    if report is not None:
        kwargs["config"] = {**kwargs["config"], "consolidation": report}
    kwargs.update(overrides)
    return Crawl(**kwargs)


def _compile(stmt) -> str:
    """Render a SQLAlchemy statement with literal binds (best effort)."""
    try:
        return str(stmt.compile(compile_kwargs={"literal_binds": True}))
    except Exception:
        return str(stmt)


async def _make_groups(redis, crawl_id, *, persist_groups=True):
    """Create the worker + persistence consumer groups for a crawl."""
    await redis.xgroup_create(
        tasks_key(crawl_id), consumer_group_name(crawl_id), id="0", mkstream=True
    )
    if persist_groups:
        for stream in (
            results_key(crawl_id),
            telemetry_key(crawl_id),
            dlq_key(crawl_id),
        ):
            await redis.xgroup_create(
                stream, persist_consumer_group_name(crawl_id), id="0", mkstream=True
            )


async def _set_workers_done(redis, crawl_id):
    await redis.set(f"crawl:{crawl_id}:control:workers_done", "1")


async def _drain_results_stream(redis, crawl_id):
    """Simulate the persistence worker consuming every unread result."""
    group = persist_consumer_group_name(crawl_id)
    stream = results_key(crawl_id)
    read = await redis.xreadgroup(group, "persist-0", {stream: ">"}, count=100)
    for _stream, messages in read or []:
        for message_id, _fields in messages:
            await redis.xack(stream, group, message_id)


# ---------------------------------------------------------------------------
# The shared drain gate
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_gate_false_without_workers_done(fake_redis):
    """No flag, no finish — even with every stream empty."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    assert await crawl_fully_drained(fake_redis, crawl_id) is False


@pytest.mark.asyncio
async def test_gate_true_when_fully_drained(fake_redis):
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    assert await crawl_fully_drained(fake_redis, crawl_id) is True


@pytest.mark.asyncio
async def test_gate_true_without_persist_groups_when_streams_empty(fake_redis):
    """Persistence groups never created + empty streams: nothing to consume."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id, persist_groups=False)
    await _set_workers_done(fake_redis, crawl_id)
    assert await crawl_fully_drained(fake_redis, crawl_id) is True


@pytest.mark.asyncio
async def test_gate_false_with_unread_result_lag(fake_redis):
    """The exact N4 signature: flag set, every PEL empty, 5 results unread.

    An XPENDING-only check sees 0 pending everywhere and would call this
    drained. The lag check is what catches it.
    """
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    for i in range(5):
        await fake_redis.xadd(
            results_key(crawl_id), {"url": f"https://example.com/page-{i}"}
        )

    assert await crawl_fully_drained(fake_redis, crawl_id) is False

    # Once the persistence worker consumes them, the gate opens.
    await _drain_results_stream(fake_redis, crawl_id)
    assert await crawl_fully_drained(fake_redis, crawl_id) is True


@pytest.mark.asyncio
async def test_gate_false_with_pending_result(fake_redis):
    """A result delivered to the persistence worker but never acked."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    msg_id = await fake_redis.xadd(
        results_key(crawl_id), {"url": "https://example.com/page-1"}
    )
    await fake_redis.xreadgroup(
        persist_consumer_group_name(crawl_id),
        "persist-0",
        {results_key(crawl_id): ">"},
        count=1,
    )

    assert await crawl_fully_drained(fake_redis, crawl_id) is False

    await fake_redis.xack(
        results_key(crawl_id), persist_consumer_group_name(crawl_id), msg_id
    )
    assert await crawl_fully_drained(fake_redis, crawl_id) is True


@pytest.mark.asyncio
async def test_gate_false_with_unread_task_lag(fake_redis):
    """A task never delivered to any worker blocks the gate."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    await fake_redis.xadd(tasks_key(crawl_id), {"url": "https://example.com/"})

    assert await crawl_fully_drained(fake_redis, crawl_id) is False


@pytest.mark.asyncio
async def test_gate_false_with_unread_telemetry_and_dlq(fake_redis):
    """Unread telemetry / DLQ messages block the gate, one stream at a time."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)

    await fake_redis.xadd(
        telemetry_key(crawl_id), {"target_url": "https://example.com/x"}
    )
    assert await crawl_fully_drained(fake_redis, crawl_id) is False

    group = persist_consumer_group_name(crawl_id)
    read = await fake_redis.xreadgroup(
        group, "persist-0", {telemetry_key(crawl_id): ">"}, count=10
    )
    for _s, messages in read or []:
        for message_id, _f in messages:
            await fake_redis.xack(telemetry_key(crawl_id), group, message_id)
    assert await crawl_fully_drained(fake_redis, crawl_id) is True

    await fake_redis.xadd(dlq_key(crawl_id), {"url": "https://example.com/broken"})
    assert await crawl_fully_drained(fake_redis, crawl_id) is False


@pytest.mark.asyncio
async def test_gate_false_with_processing_lock(fake_redis):
    """An in-flight processing lock blocks the gate even when streams drain."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    await fake_redis.set(f"crawl:{crawl_id}:lock:processing:fp-abc", "1")

    assert await crawl_fully_drained(fake_redis, crawl_id) is False

    await fake_redis.delete(f"crawl:{crawl_id}:lock:processing:fp-abc")
    assert await crawl_fully_drained(fake_redis, crawl_id) is True


@pytest.mark.asyncio
async def test_gate_false_when_persist_group_missing_but_stream_nonempty(fake_redis):
    """Results sitting in a stream no persistence group ever read."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id, persist_groups=False)
    await _set_workers_done(fake_redis, crawl_id)
    await fake_redis.xadd(results_key(crawl_id), {"url": "https://example.com/orphan"})

    assert await crawl_fully_drained(fake_redis, crawl_id) is False


@pytest.mark.asyncio
async def test_evaluate_crawl_completion_is_the_same_gate(fake_redis):
    """The janitor's check is the shared gate now, not a second gate."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    # Streams drained but no workers_done: not complete (the janitor's
    # old gate would have said True here).
    assert await evaluate_crawl_completion(fake_redis, crawl_id) is False

    await _set_workers_done(fake_redis, crawl_id)
    assert await evaluate_crawl_completion(fake_redis, crawl_id) is True

    await fake_redis.xadd(results_key(crawl_id), {"url": "https://example.com/late"})
    assert await evaluate_crawl_completion(fake_redis, crawl_id) is False


# ---------------------------------------------------------------------------
# No auto-consolidation while draining (status + get_crawl)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_status_does_not_consolidate_while_results_unread(fake_redis):
    """The N4 trigger: a routine status poll with workers_done + 5 unread results."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    for i in range(5):
        await fake_redis.xadd(
            results_key(crawl_id), {"url": f"https://example.com/page-{i}"}
        )

    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=_running_crawl()),
            _result(scalar_one=4),  # findings count: only the homepage's so far
            _inventory_result([("processed", None, 1)]),
        ]
    )

    with patch(
        "app.consolidation.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_not_called()
    assert data.status == "running"
    assert data.pages_processed == 1
    assert data.findings_count == 4


@pytest.mark.asyncio
async def test_status_consolidates_once_fully_drained(fake_redis):
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)

    finished = _running_crawl(
        status="finished",
        pages_processed=6,
        pages_discovered=8,
        finished_at=datetime.datetime.now(datetime.UTC),
        consolidated_report={"pages_processed": 6},
    )
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=_running_crawl(pages_processed=6)),
            _result(scalar_one_or_none=finished),  # re-fetch after consolidation
            _result(scalar_one=35),
            _inventory_result([("processed", None, 6)]),
        ]
    )

    with patch(
        "app.consolidation.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        mock_consolidate.return_value = {"pages_processed": 6}
        data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_awaited_once()
    assert data.status == "finished"
    assert data.pages_processed == 6
    assert data.findings_count == 35


@pytest.mark.asyncio
async def test_get_crawl_does_not_consolidate_while_results_unread(fake_redis):
    """The second N4 trigger: get_crawl fired in parallel with get_crawl_status."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    for i in range(5):
        await fake_redis.xadd(
            results_key(crawl_id), {"url": f"https://example.com/page-{i}"}
        )

    session = _mock_session_with_results(
        [_result(scalar_one_or_none=_running_crawl())]
    )

    with patch(
        "app.consolidation.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        data = await get_crawl(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_not_called()
    assert data.status == "running"
    assert data.pages_processed == 1


@pytest.mark.asyncio
async def test_get_crawl_consolidates_when_fully_drained(fake_redis):
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)

    finished = _running_crawl(
        status="finished",
        pages_processed=6,
        pages_discovered=8,
        finished_at=datetime.datetime.now(datetime.UTC),
        consolidated_report={"pages_processed": 6},
    )
    session = _mock_session_with_results(
        [
            _result(scalar_one_or_none=_running_crawl(pages_processed=6)),
            _result(scalar_one_or_none=finished),
        ]
    )

    with patch(
        "app.consolidation.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        mock_consolidate.return_value = {"pages_processed": 6}
        data = await get_crawl(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_awaited_once()
    assert data.status == "finished"
    assert data.pages_processed == 6


# ---------------------------------------------------------------------------
# No resurrection of a terminal crawl
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_result_message_does_not_resurrect_finished_crawl():
    """A late result must increment the counter but never flip status back."""
    mock_session = AsyncMock()
    mock_session.add = MagicMock()
    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = Crawl(
        id=uuid.uuid4(),
        target_url="https://example.com",
        target_domain="example.com",
    )
    mock_result.scalar_one.return_value = 42
    mock_session.execute.return_value = mock_result

    payload = {
        "schema_version": "1",
        "crawl_id": "test-crawl",
        "url": "https://example.com/about/",
        "status_code": "200",
        "raw_markdown": "# About Us\n\nContact: info@example.com",
        "contacts": '{"emails": ["info@example.com"], "phones": []}',
        "extraction_methods": '["markitdown"]',
        "domain": "example.com",
    }

    with patch(
        "app.persistence_worker.storage_client.upload_markdown",
        new_callable=AsyncMock,
    ) as mock_upload:
        mock_upload.return_value = "appwrite_md_file_123"
        await process_result_message(mock_session, "test-crawl", "msg-1", payload)

    crawl_updates = [
        _compile(call.args[0])
        for call in mock_session.execute.call_args_list
        if call.args
        and "UPDATE" in str(call.args[0]).upper()
        and "crawls" in str(call.args[0]).lower()
    ]
    # The counter increment: sets pages_processed, never touches status.
    counter_updates = [
        s for s in crawl_updates if "pages_processed" in s and "status" not in s
    ]
    assert len(counter_updates) == 1
    # The status flip: sets status='running' ONLY for non-terminal rows.
    status_updates = [s for s in crawl_updates if "status" in s]
    assert len(status_updates) == 1
    assert "running" in status_updates[0]
    assert "NOT IN" in status_updates[0]
    for terminal in ("finished", "completed", "failed", "cancelled"):
        assert terminal in status_updates[0]


# ---------------------------------------------------------------------------
# Manual consolidate: 409 while draining
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_manual_consolidate_409_while_draining(fake_redis):
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    for i in range(5):
        await fake_redis.xadd(
            results_key(crawl_id), {"url": f"https://example.com/page-{i}"}
        )

    session = _mock_session_with_results(
        [_result(scalar_one_or_none=_running_crawl())]
    )

    with patch(
        "app.api.routes.control.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        with pytest.raises(HTTPException) as exc_info:
            await trigger_consolidation(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_not_called()
    assert exc_info.value.status_code == 409
    assert "still draining" in exc_info.value.detail


@pytest.mark.asyncio
async def test_manual_consolidate_proceeds_when_drained(fake_redis):
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)

    session = _mock_session_with_results(
        [_result(scalar_one_or_none=_running_crawl(pages_processed=6))]
    )

    with patch(
        "app.api.routes.control.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        mock_consolidate.return_value = {"pages_processed": 6}
        response = await trigger_consolidation(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_awaited_once()
    assert response.current_status == "finished"
    assert response.previous_status == "running"


@pytest.mark.asyncio
async def test_manual_consolidate_allows_already_finished_crawl(fake_redis):
    """Re-consolidating a finished crawl stays possible even if Redis
    drain state is gone (e.g. the workers_done flag's 2 h TTL expired)."""
    crawl_id = "test-crawl-01"
    finished = _running_crawl(
        status="finished",
        pages_processed=6,
        finished_at=datetime.datetime.now(datetime.UTC),
        consolidated_report={"pages_processed": 6},
    )
    session = _mock_session_with_results(
        [_result(scalar_one_or_none=finished)]
    )

    with patch(
        "app.api.routes.control.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        mock_consolidate.return_value = {"pages_processed": 6}
        response = await trigger_consolidation(crawl_id, db=session, redis=fake_redis)

    mock_consolidate.assert_awaited_once()
    assert response.current_status == "finished"


# ---------------------------------------------------------------------------
# Consolidation never lowers the live pages_processed counter
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_consolidate_crawl_never_lowers_pages_processed():
    """N4 corollary: consolidation #1 reset the counter 2 -> 1 because it
    overwrote the live counter with the at-that-instant Page-row count
    (a duplicate result message had incremented the counter twice for
    one upserted Page row). The final count is the max of the two."""
    crawl = _running_crawl(pages_processed=2, pages_discovered=7)
    session = _mock_session_with_results(
        [
            _result(scalar_one=1),  # §1 Page-row count: 1 row
            _result(scalar_one=0),  # failed
            _result(scalar_one=0),  # dropped telemetry
            _result(scalar_one=0),  # pages with unembedded chunks
            _inventory_result([("processed", None, 1)]),  # inventory (N5)
            _result(all=[]),  # contacts rollup
            _result(all=[]),  # pages data
            _result(all=[]),  # anchor links
            _result(scalar_one_or_none=crawl),  # §6 crawl row: counter is 2
            _result(),  # final UPDATE
            _result(scalar_one_or_none=None),  # status_changed event insert
            _result(scalar_one_or_none=None),  # completed event insert
        ]
    )

    report = await consolidate_crawl(session, crawl.id, "test-crawl-01", redis=None)

    assert report["pages_processed"] == 2
    update_statements = [
        call.args[0]
        for call in session.execute.call_args_list
        if call.args and "UPDATE" in str(call.args[0]).upper()
    ]
    assert len(update_statements) == 1
    params = update_statements[0].compile().params
    assert params["pages_processed"] == 2
    assert params["pages_discovered"] == 7


# ---------------------------------------------------------------------------
# End-to-end N4 regression
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_n4_regression_end_to_end(fake_redis):
    """Replay the live N4 timeline against the status endpoint:

    1 page persisted, workers_done set, 5 results still unread
    -> the status poll must NOT consolidate (live: it did, at 1/4).
    Drain the 5 results -> the next poll consolidates exactly once,
    with the final counts; a further poll does not consolidate again.
    """
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    for i in range(5):
        await fake_redis.xadd(
            results_key(crawl_id), {"url": f"https://example.com/page-{i}"}
        )

    with patch(
        "app.consolidation.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        mock_consolidate.return_value = {"pages_processed": 6}

        # Poll 1 — mid-flight: 1 processed / 4 findings, 5 results unread.
        session = _mock_session_with_results(
            [
                _result(scalar_one_or_none=_running_crawl()),
                _result(scalar_one=4),
                _inventory_result([("processed", None, 1)]),
            ]
        )
        data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)
        assert data.status == "running"
        assert data.pages_processed == 1
        assert data.findings_count == 4
        mock_consolidate.assert_not_called()

        # The persistence worker catches up: all 5 results consumed.
        await _drain_results_stream(fake_redis, crawl_id)

        # Poll 2 — drained: consolidation fires exactly once.
        finished = _running_crawl(
            status="finished",
            pages_processed=6,
            pages_discovered=8,
            finished_at=datetime.datetime.now(datetime.UTC),
            consolidated_report={"pages_processed": 6},
        )
        session = _mock_session_with_results(
            [
                _result(scalar_one_or_none=_running_crawl(pages_processed=6)),
                _result(scalar_one_or_none=finished),
                _result(scalar_one=35),
                _inventory_result([("processed", None, 6)]),
            ]
        )
        data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)
        assert data.status == "finished"
        assert data.pages_processed == 6
        assert data.findings_count == 35
        mock_consolidate.assert_awaited_once()

        # Poll 3 — already finished: no second consolidation.
        session = _mock_session_with_results(
            [
                _result(scalar_one_or_none=finished),
                _result(scalar_one=35),
                _inventory_result([("processed", None, 6)]),
            ]
        )
        data = await get_crawl_status(crawl_id, db=session, redis=fake_redis)
        assert data.status == "finished"
        assert data.pages_processed == 6
        mock_consolidate.assert_awaited_once()


@pytest.mark.asyncio
async def test_auto_consolidate_if_drained_uses_shared_gate(fake_redis):
    """The persistence loop's trigger goes through the same gate."""
    crawl_id = "test-crawl-01"
    await _make_groups(fake_redis, crawl_id)
    await _set_workers_done(fake_redis, crawl_id)
    await fake_redis.xadd(results_key(crawl_id), {"url": "https://example.com/late"})

    session_factory = MagicMock()
    with patch(
        "app.consolidation.consolidate_crawl", new_callable=AsyncMock
    ) as mock_consolidate:
        assert (
            await auto_consolidate_if_drained(
                fake_redis, session_factory, crawl_id, tasks_key(crawl_id)
            )
            is False
        )
        mock_consolidate.assert_not_called()

        await _drain_results_stream(fake_redis, crawl_id)
        session = _mock_session_with_results([])
        session_factory.return_value.__aenter__ = AsyncMock(return_value=session)
        session_factory.return_value.__aexit__ = AsyncMock(return_value=False)
        assert (
            await auto_consolidate_if_drained(
                fake_redis, session_factory, crawl_id, tasks_key(crawl_id)
            )
            is True
        )
        mock_consolidate.assert_awaited_once()
