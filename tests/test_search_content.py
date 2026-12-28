"""
tests/test_search_content.py
============================
Regression tests for query layer Phase 1: Postgres full-text search
over page content.

Covers: the search handler issues a query using plainto_tsquery and
ts_rank with the URL ILIKE fallback, matched_in is a real per-row value
("content" for a content hit, "url" for a URL-only hit), and the snippet
comes from ts_headline rather than the always-NULL summary.
"""

from __future__ import annotations

import uuid
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient
from sqlalchemy.dialects import postgresql

from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis
from app.models.schema import Page
from app.search_text import SEARCH_TEXT_MAX_CHARS, markdown_to_search_text


# ---------------------------------------------------------------------------
# Shared fixtures (same shape as tests/test_api.py)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def test_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture
async def mock_db_session() -> AsyncMock:
    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    return session


@pytest_asyncio.fixture
async def client(mock_db_session: AsyncMock, test_redis) -> AsyncGenerator[AsyncClient, None]:
    app = create_app()

    async def override_get_db():
        yield mock_db_session

    async def override_get_redis():
        yield test_redis

    async def override_auth(request: Request):
        principal = Principal(subject="test-operator", actor_type="operator")
        request.state.principal = principal
        return principal

    async def override_audit(*_args):
        return None

    async def override_dependency_checker():
        return {
            "redis": {"status": "ok", "detail": "redis://localhost:6379"},
            "postgres": {"status": "ok", "detail": "SELECT 1 succeeded"},
            "appwrite": {"status": "ok", "detail": "bucket reachable"},
        }

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    app.dependency_overrides[require_authenticated_principal] = override_auth
    app.state.audit_action_writer = override_audit
    app.state.dependency_checker = override_dependency_checker

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


def _crawl_exists_result(crawl_uuid):
    res = MagicMock()
    res.scalar_one_or_none.return_value = crawl_uuid
    return res


def _count_result(total: int):
    res = MagicMock()
    res.scalar_one.return_value = total
    return res


def _rows_result(rows):
    res = MagicMock()
    res.all.return_value = rows
    return res


def _search_side_effect(crawl_uuid, total, rows):
    return [_crawl_exists_result(crawl_uuid), _count_result(total), _rows_result(rows)]


def _page(page_id, crawl_uuid, url, summary=None):
    return Page(
        id=page_id,
        crawl_id=crawl_uuid,
        url=url,
        canonical_url=url,
        summary=summary,
        metadata_={"title": f"Page {page_id}"},
    )


def _compiled_sql(statement) -> str:
    # No literal_binds: the 'english' regconfig argument has no literal
    # renderer, and the assertions only need function and column names.
    return str(statement.compile(dialect=postgresql.dialect()))


# ---------------------------------------------------------------------------
# The search query itself
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_search_uses_full_text_query_with_url_fallback(
    client: AsyncClient, mock_db_session: AsyncMock
):
    """The rows query matches with plainto_tsquery/ts_rank and keeps ILIKE on URLs."""
    crawl_uuid = uuid.uuid4()
    mock_db_session.execute.side_effect = _search_side_effect(crawl_uuid, 0, [])

    resp = await client.get(f"/api/crawls/{crawl_uuid}/search?q=ongoing+project")
    assert resp.status_code == 200

    # Exactly three executes: crawl check, count, rows. No extra query
    # may run before the count.
    assert mock_db_session.execute.await_count == 3
    rows_stmt = mock_db_session.execute.call_args_list[2].args[0]
    sql = _compiled_sql(rows_stmt)
    lowered = sql.lower()
    assert "plainto_tsquery" in lowered
    assert "ts_rank" in lowered
    assert "ts_headline" in lowered
    assert "ilike" in lowered
    assert "search_vector" in lowered
    assert "search_text" in lowered


@pytest.mark.asyncio
async def test_search_unknown_crawl_returns_404(
    client: AsyncClient, mock_db_session: AsyncMock
):
    res = MagicMock()
    res.scalar_one_or_none.return_value = None
    mock_db_session.execute.return_value = res

    resp = await client.get("/api/crawls/11111111-2222-3333-4444-555555555555/search?q=test")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# matched_in and snippet
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_matched_in_is_content_for_content_hit_and_url_for_url_hit(
    client: AsyncClient, mock_db_session: AsyncMock
):
    crawl_uuid = uuid.uuid4()
    content_page = _page(1, crawl_uuid, "https://example.com/about")
    url_page = _page(2, crawl_uuid, "https://example.com/ongoing-project", summary="About page")
    rows = [
        (content_page, 0.9, "headline with <b>project</b>", True, False),
        (url_page, 0.0, None, False, True),
    ]
    mock_db_session.execute.side_effect = _search_side_effect(crawl_uuid, 2, rows)

    resp = await client.get(f"/api/crawls/{crawl_uuid}/search?q=project")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 2
    assert len(data["results"]) == 2
    assert data["results"][0]["matched_in"] == "content"
    assert data["results"][1]["matched_in"] == "url"


@pytest.mark.asyncio
async def test_snippet_comes_from_ts_headline_not_null_summary(
    client: AsyncClient, mock_db_session: AsyncMock
):
    """Summary is NULL on every live row, so the snippet must come from ts_headline."""
    crawl_uuid = uuid.uuid4()
    page = _page(1, crawl_uuid, "https://example.com/about", summary=None)
    headline = "We run an <b>ongoing project</b> in Jos."
    rows = [(page, 0.8, headline, True, False)]
    mock_db_session.execute.side_effect = _search_side_effect(crawl_uuid, 1, rows)

    resp = await client.get(f"/api/crawls/{crawl_uuid}/search?q=ongoing+project")
    assert resp.status_code == 200
    result = resp.json()["results"][0]
    assert result["snippet"] == headline
    assert result["matched_in"] == "content"


@pytest.mark.asyncio
async def test_url_only_hit_falls_back_to_summary_snippet(
    client: AsyncClient, mock_db_session: AsyncMock
):
    crawl_uuid = uuid.uuid4()
    page = _page(1, crawl_uuid, "https://example.com/ongoing-project", summary="About page")
    rows = [(page, 0.0, None, False, True)]
    mock_db_session.execute.side_effect = _search_side_effect(crawl_uuid, 1, rows)

    resp = await client.get(f"/api/crawls/{crawl_uuid}/search?q=ongoing")
    assert resp.status_code == 200
    result = resp.json()["results"][0]
    assert result["matched_in"] == "url"
    assert result["snippet"] == "About page"


# ---------------------------------------------------------------------------
# markdown_to_search_text
# ---------------------------------------------------------------------------


def test_markdown_to_search_text_strips_markup():
    text = markdown_to_search_text(
        "# About Us\n\nSee [our work](/work) and ![logo](/logo.png).\n\n```python\nprint('hi')\n```\n\n*Bold* and `code` stay as words."
    )
    assert "#" not in text
    assert "About Us" in text
    assert "our work" in text
    assert "/work" not in text
    assert "logo.png" not in text
    assert "```" not in text
    assert "Bold" in text


def test_markdown_to_search_text_caps_at_200k_chars():
    text = markdown_to_search_text("x" * (SEARCH_TEXT_MAX_CHARS + 5000))
    assert len(text) == SEARCH_TEXT_MAX_CHARS
    assert SEARCH_TEXT_MAX_CHARS == 200_000


def test_markdown_to_search_text_strips_nul_bytes():
    # A crawled file URL (an image, a PDF) can carry binary bytes into
    # the stored text, and Postgres rejects 0x00 in a UTF8 text column.
    text = markdown_to_search_text("plain\x00text\x00here")
    assert "\x00" not in text
    assert text == "plaintexthere"


def test_markdown_to_search_text_empty_in_gives_empty_out():
    assert markdown_to_search_text("") == ""
    assert markdown_to_search_text(None) == ""
