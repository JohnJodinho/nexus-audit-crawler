"""Tests for query layer Stage 4: deterministic entity nodes.

The entity graph is built from deterministic extraction only: small
model NER for PERSON and ORG names, and team-page structure parsing
for names with roles from a closed vocabulary. No keyword list
anywhere. The graph tables are migration 7; entities link to chunks
for citations, and edges are co_occurs (same chunk) and has_role
(team-page structure).
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest
import pytest_asyncio
from fastapi import Request
from httpx import ASGITransport, AsyncClient

from app.api.app import create_app
from app.api.auth import Principal, require_authenticated_principal
from app.api.deps import get_db, get_redis
from app.graph_entities import (
    NER_MAX_CHARS,
    build_role_edges,
    extract_named_entities,
    extract_structured_entities,
    link_entities_to_chunks,
    normalize_entity_name,
    store_page_entities,
)
from app.models.schema import GraphEdge, GraphEntity, GraphEntityMention

CRAWL_ID = "test-crawl-001"
CRAWL_UUID = uuid.uuid5(uuid.NAMESPACE_URL, CRAWL_ID)


# ---------------------------------------------------------------------------
# Pure extraction
# ---------------------------------------------------------------------------


def test_normalize_entity_name_strips_article_and_whitespace():
    assert normalize_entity_name("the Zibeh Institute of Technology") == (
        "Zibeh Institute of Technology"
    )
    assert normalize_entity_name("  Ada   Lovelace  ") == "Ada Lovelace"
    assert normalize_entity_name("An  Example  Org") == "Example Org"


def test_structured_entities_comma_form():
    entities = extract_structured_entities("Ada Lovelace, Managing Director\n")
    assert len(entities) == 1
    assert entities[0]["name"] == "Ada Lovelace"
    assert entities[0]["label"] == "PERSON"
    assert entities[0]["role"] == "Managing Director"
    assert entities[0]["source"] == "structure"


def test_structured_entities_dash_and_colon_forms():
    text = (
        "John Smith - Head of Engineering\n"
        "Managing Director: Jane Doe\n"
        "Dr. Emeka Okafor, Founder\n"
    )
    entities = extract_structured_entities(text)
    by_name = {e["name"]: e for e in entities}
    assert by_name["John Smith"]["role"] == "Head of Engineering"
    assert by_name["Jane Doe"]["role"] == "Managing Director"
    assert by_name["Emeka Okafor"]["role"] == "Founder"


def test_structured_entities_rejects_non_roles_and_bare_words():
    text = (
        "Our Team\n"
        "Director\n"
        "Ada Lovelace, Chief Happiness Officer\n"
        "some lowercase name, Manager\n"
    )
    assert extract_structured_entities(text) == []


def test_structured_entities_ignores_markdown_markers():
    text = "- **Ada Lovelace**, Managing Director\n## John Smith - Director\n"
    entities = extract_structured_entities(text)
    by_name = {e["name"]: e for e in entities}
    assert by_name["Ada Lovelace"]["role"] == "Managing Director"
    assert by_name["John Smith"]["role"] == "Director"


def test_link_entities_to_chunks_case_insensitive_word_boundaries():
    entities = [
        {"name": "ZIT", "label": "ORG"},
        {"name": "Ada Lovelace", "label": "PERSON"},
    ]
    chunks = [
        {"id": 1, "text": "Welcome to zit, home of Ada lovelace."},
        {"id": 2, "text": "The ZITech programme runs here."},
        {"id": 3, "text": "Nothing relevant in this chunk."},
    ]
    mentions = link_entities_to_chunks(entities, chunks)
    pairs = {(m["entity_name"], m["chunk_id"]) for m in mentions}
    assert ("ZIT", 1) in pairs
    assert ("Ada Lovelace", 1) in pairs
    assert ("ZIT", 2) not in pairs
    assert ("ZIT", 3) not in pairs


async def test_extract_named_entities_strips_articles():
    class _FakeClient:
        async def extract_names(self, text):
            return [
                {"text": "the Zibeh Institute", "label": "ORG"},
                {"text": "Ada Lovelace", "label": "PERSON"},
                {"text": "Lagos", "label": "GPE"},
            ]

    entities = await extract_named_entities(_FakeClient(), "some text")
    assert len(entities) == 2
    assert entities[0]["name"] == "Zibeh Institute"
    assert entities[0]["label"] == "ORG"
    assert entities[0]["source"] == "ner"
    assert entities[1]["name"] == "Ada Lovelace"


async def test_extract_named_entities_dedupes_repeated_spans():
    # The live NER model returns one span per occurrence: the ZIT
    # id-card page returns PDF, JPEG, PNG and MB three times each.
    # The mentions table holds one row per (entity, chunk) pair, so
    # the repeats must be dropped here or the store fails with an
    # IntegrityError on the second insert of the same pair.
    class _FakeClient:
        async def extract_names(self, text):
            spans = []
            for name in ("PDF", "JPEG", "PNG", "MB"):
                spans.extend([{"text": name, "label": "ORG"}] * 3)
            spans.append(
                {"text": "Zibeh Institute of Technology", "label": "ORG"}
            )
            return spans

    entities = await extract_named_entities(_FakeClient(), "some text")
    assert [e["name"] for e in entities] == [
        "PDF",
        "JPEG",
        "PNG",
        "MB",
        "Zibeh Institute of Technology",
    ]


def test_ner_max_chars_matches_service_limit():
    # The NER endpoint rejects text over 2048 chars / 512 tokens
    # with 400 text_too_long, which the backfill saw on long course
    # pages. The cap must stay at the documented service limit.
    assert NER_MAX_CHARS == 2048


async def test_extract_named_entities_caps_input_at_service_limit():
    class _FakeClient:
        def __init__(self):
            self.received = None

        async def extract_names(self, text):
            self.received = text
            return []

    client = _FakeClient()
    await extract_named_entities(client, "x" * 5000)
    assert client.received is not None
    assert len(client.received) == 2048


def test_link_entities_to_chunks_dedupes_repeat_mentions():
    # The same name may arrive twice, once from NER and once from
    # structure parsing. One mention row per (entity, chunk) pair.
    entities = [
        {"name": "PDF", "label": "ORG"},
        {"name": "PDF", "label": "ORG"},
    ]
    chunks = [{"id": 7, "text": "The form accepts PDF uploads."}]
    mentions = link_entities_to_chunks(entities, chunks)
    assert mentions == [
        {"entity_name": "PDF", "entity_label": "ORG", "chunk_id": 7}
    ]


def test_build_role_edges_dedupes_person_in_two_chunks():
    # The edges table holds one row per (crawl, source, target,
    # relation, role), so a person mentioned in two chunks must
    # produce one edge, keeping the first chunk as evidence.
    entities = [
        {
            "name": "Ada Lovelace",
            "label": "PERSON",
            "role": "Managing Director",
            "source": "structure",
        },
        {"name": "ZIT", "label": "ORG", "role": "", "source": "ner"},
    ]
    mentions = [
        {"entity_name": "Ada Lovelace", "entity_label": "PERSON", "chunk_id": 10},
        {"entity_name": "Ada Lovelace", "entity_label": "PERSON", "chunk_id": 11},
        {"entity_name": "ZIT", "entity_label": "ORG", "chunk_id": 10},
    ]
    edges = build_role_edges(entities, mentions, "ZIT")
    assert len(edges) == 1
    assert edges[0]["source_name"] == "Ada Lovelace"
    assert edges[0]["target_name"] == "ZIT"
    assert edges[0]["role"] == "Managing Director"
    assert edges[0]["chunk_id"] == 10


# ---------------------------------------------------------------------------
# Storage (fake session, structural test)
# ---------------------------------------------------------------------------


class _FakeResult:
    def __init__(self, scalar_one_or_none=None, rowcount=0):
        self._scalar_one_or_none = scalar_one_or_none
        self.rowcount = rowcount

    def scalar_one_or_none(self):
        return self._scalar_one_or_none

    def scalars(self):
        return self

    def all(self):
        return []


class _FakeSession:
    """Records execute/add/flush calls for store_page_entities."""

    def __init__(self):
        self.executed: list = []
        self.added: list = []
        self.flushed = 0
        self._next_id = 1

    async def execute(self, stmt, params=None):
        self.executed.append((str(stmt), params))
        return _FakeResult(scalar_one_or_none=None, rowcount=0)

    def add(self, obj):
        # Simulate the database assigning an id on flush.
        if isinstance(obj, GraphEntity) and getattr(obj, "id", None) is None:
            obj.id = self._next_id
            self._next_id += 1
        self.added.append(obj)

    async def flush(self):
        self.flushed += 1


async def test_store_page_entities_writes_rows_and_recomputes():
    session = _FakeSession()
    entities = [
        {"name": "Ada Lovelace", "label": "PERSON", "source": "ner"},
        {"name": "ZIT", "label": "ORG", "source": "ner"},
    ]
    mentions = [
        {"entity_name": "Ada Lovelace", "entity_label": "PERSON", "chunk_id": 10},
        {"entity_name": "ZIT", "entity_label": "ORG", "chunk_id": 10},
        {"entity_name": "ZIT", "entity_label": "ORG", "chunk_id": 11},
    ]
    role_edges = [
        {
            "source_name": "Ada Lovelace",
            "source_label": "PERSON",
            "target_name": "ZIT",
            "target_label": "ORG",
            "role": "Managing Director",
            "chunk_id": 10,
        }
    ]
    counts = await store_page_entities(
        session, CRAWL_UUID, 5, entities, mentions, role_edges
    )
    assert counts["entities"] == 2
    assert counts["mentions"] == 3
    assert counts["role_edges"] == 1
    added_entities = [o for o in session.added if isinstance(o, GraphEntity)]
    added_mentions = [o for o in session.added if isinstance(o, GraphEntityMention)]
    added_edges = [o for o in session.added if isinstance(o, GraphEdge)]
    assert len(added_entities) == 2
    assert len(added_mentions) == 3
    assert len(added_edges) == 1
    assert added_edges[0].relation == "has_role"
    assert added_edges[0].role == "Managing Director"
    executed_sql = " ".join(stmt for stmt, _ in session.executed)
    assert "co_occurs" in executed_sql
    assert "mention_count" in executed_sql


# ---------------------------------------------------------------------------
# Endpoints (mocked DB, same pattern as the ask tests)
# ---------------------------------------------------------------------------


def _result_for(stmt_text, entities, edges):
    result = MagicMock()
    if "graph_entities" in stmt_text and "graph_edges" not in stmt_text:
        result.scalars.return_value.all.return_value = entities
    elif "graph_edges" in stmt_text:
        result.scalars.return_value.all.return_value = edges
    elif "graph_entity_mentions" in stmt_text:
        result.scalars.return_value.all.return_value = []
    else:
        result.scalar_one_or_none.return_value = CRAWL_UUID
    return result


@pytest_asyncio.fixture
async def mock_db_session() -> AsyncMock:
    session = AsyncMock()
    session.add = MagicMock()
    session.commit = AsyncMock()
    session.flush = AsyncMock()
    return session


@pytest_asyncio.fixture
async def test_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture
async def client(mock_db_session: AsyncMock, test_redis):
    app = create_app()

    async def override_get_db():
        yield mock_db_session

    async def override_get_redis():
        yield test_redis

    async def override_auth(request: Request):
        principal = Principal(subject="test-operator", actor_type="operator")
        request.state.principal = principal
        return principal

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_redis] = override_get_redis
    app.dependency_overrides[require_authenticated_principal] = override_auth
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as http:
        yield http


def _entity_row(entity_id, name, label, mention_count):
    return SimpleNamespace(
        id=entity_id, name=name, label=label, source="ner",
        mention_count=mention_count,
    )


async def test_list_entities_endpoint(client, mock_db_session):
    entities = [
        _entity_row(1, "ZIT", "ORG", 12),
        _entity_row(2, "Ada Lovelace", "PERSON", 3),
    ]
    mock_db_session.execute = AsyncMock(
        side_effect=lambda stmt, *a, **k: _result_for(str(stmt), entities, [])
    )
    response = await client.get(f"/api/crawls/{CRAWL_ID}/entities")
    assert response.status_code == 200
    body = response.json()
    assert body["total_entities"] == 2
    assert body["entities"][0]["name"] == "ZIT"
    assert body["entities"][0]["mention_count"] == 12


async def test_entity_graph_endpoint_resolves_names(client, mock_db_session):
    entities = [
        _entity_row(1, "ZIT", "ORG", 12),
        _entity_row(2, "Ada Lovelace", "PERSON", 3),
    ]
    edges = [
        SimpleNamespace(
            source_entity_id=2, target_entity_id=1, relation="has_role",
            role="Managing Director", weight=1, chunk_id=10, page_id=5,
        ),
        SimpleNamespace(
            source_entity_id=1, target_entity_id=2, relation="co_occurs",
            role="", weight=2, chunk_id=10, page_id=5,
        ),
    ]
    mock_db_session.execute = AsyncMock(
        side_effect=lambda stmt, *a, **k: _result_for(str(stmt), entities, edges)
    )
    response = await client.get(f"/api/crawls/{CRAWL_ID}/entities/graph")
    assert response.status_code == 200
    body = response.json()
    assert body["total_nodes"] == 2
    assert body["total_edges"] == 2
    role_edge = next(e for e in body["edges"] if e["relation"] == "has_role")
    assert role_edge["source"] == "Ada Lovelace"
    assert role_edge["target"] == "ZIT"
    assert role_edge["role"] == "Managing Director"


async def test_entities_endpoint_unknown_crawl_404(client, mock_db_session):
    result = MagicMock()
    result.scalar_one_or_none.return_value = None
    mock_db_session.execute = AsyncMock(return_value=result)
    response = await client.get(f"/api/crawls/{CRAWL_ID}/entities")
    assert response.status_code == 404


async def test_entity_mentions_endpoint(client, mock_db_session):
    mention_rows = [
        SimpleNamespace(chunk_id=10, page_id=5),
        SimpleNamespace(chunk_id=11, page_id=5),
    ]
    result = MagicMock()
    result.scalar_one_or_none.return_value = CRAWL_UUID
    result.scalars.return_value.all.return_value = mention_rows

    async def _execute(stmt, *args, **kwargs):
        text = str(stmt)
        if "graph_entity_mentions" in text:
            return result
        check = MagicMock()
        check.scalar_one_or_none.return_value = CRAWL_UUID
        return check

    mock_db_session.execute = AsyncMock(side_effect=_execute)
    response = await client.get(f"/api/crawls/{CRAWL_ID}/entities/2/mentions")
    assert response.status_code == 200
    body = response.json()
    assert body["total_mentions"] == 2
    assert body["mentions"][0]["chunk_id"] == 10
    assert body["mentions"][1]["chunk_id"] == 11
