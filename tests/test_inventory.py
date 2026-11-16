from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql

from app.inventory import candidate_inventory_query, inventory_values, upsert_inventory


def test_inventory_values_preserves_original_and_normalizes_url():
    values = inventory_values(
        crawl_uuid=uuid4(),
        original_url="HTTPS://Example.COM/courses/?tag=python#intro",
        discovery_status="queued",
        processing_status="queued",
    )

    assert values["original_url"].endswith("#intro")
    assert values["normalized_url"] == "https://example.com/courses?tag=python"
    assert values["origin"] == "https://example.com"
    assert values["normalized_path"] == "/courses"
    assert values["query_parameters"] == {"tag": "python"}


def test_inventory_candidate_query_scopes_crawl_origin_and_path():
    statement = candidate_inventory_query(
        crawl_uuid=uuid4(),
        origin="https://example.com",
        path_prefix="/courses",
    )

    sql = str(statement)
    assert "url_inventory.crawl_id" in sql
    assert "url_inventory.origin" in sql
    assert "url_inventory.normalized_path" in sql


@pytest.mark.asyncio
async def test_late_queued_upsert_preserves_terminal_inventory_state():
    session = AsyncMock()

    await upsert_inventory(
        session,
        crawl_uuid=uuid4(),
        original_url="https://example.com/about",
        discovery_status="queued",
        processing_status="queued",
    )

    statement = session.execute.await_args.args[0]
    sql = str(statement.compile(dialect=postgresql.dialect())).lower()

    assert "coalesce(excluded.page_id, url_inventory.page_id)" in sql
    assert "url_inventory.processing_status in" in sql
    assert "then url_inventory.processing_status else excluded.processing_status end" in sql
