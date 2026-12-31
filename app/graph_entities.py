"""Deterministic entity extraction for the query layer (Stage 4).

Entities are the graph nodes: PERSON and ORG names found in crawled
pages. Extraction is deterministic and uses two kinds only, per the
locked GraphRAG design (25 Dec 2026):

- A small NER model (spaCy, via the embedding service) for PERSON and
  ORG names in running text. It runs on CPU, and entities carry their
  source page and chunk, with raw text retrieval as the fallback when
  extraction misses.
- Page structure parsing for team pages: a name before a dash, comma
  or colon and a role after it, with the role from a small closed
  vocabulary. This gives PERSON nodes with a has_role edge to the
  organisation named on the same page.

Formal regex patterns for emails, phones, dates and URLs are not
entity extraction; contacts already live in page_contacts. There is
no keyword list anywhere. Open-ended mentions are answered at query
time from the question itself, using full-text search plus embeddings.

Edges:
- co_occurs: two entities in the same chunk. One edge per unordered
  pair per crawl, weight is the number of shared chunks. Recomputed
  for the whole crawl from the mentions table whenever a page is
  rebuilt, so the weight is always the true total.
- has_role: a PERSON with a role in an ORG, from team-page structure.
  One edge per person, org and role. A role is stored as an edge only
  when an ORG is identified on the same page; the PERSON node is kept
  either way, and the role text stays in the chunk for retrieval.

The persistence worker never runs extraction: it must stay fast and
must not fail a persist on a Space outage. Extraction runs after
persist, in the embed worker (one NER request per page, best effort,
never failing the embed job) and in the backfill script, which is the
safety net for pages crawled before this stage existed.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from sqlalchemy import delete, func, insert, select, text, update

from app.chunking import CHUNKER_VERSION
from app.embedding_client import EmbeddingClient, EmbeddingError, strip_leading_article
from app.models.schema import GraphEdge, GraphEntity, GraphEntityMention, Page, PageChunk

log = logging.getLogger("audit_crawler.graph_entities")

# NER input cap. The NER endpoint rejects text over its documented
# limit of 2048 chars / 512 tokens with 400 text_too_long, so the
# input is capped at that limit. One request per page, unchanged.
# Team, about and home pages, where people and orgs are named, are
# far shorter than this cap. Structure parsing still runs over every
# chunk, so team-page names are caught even on long pages.
NER_MAX_CHARS = 2048

# Closed role vocabulary for team-page structure parsing. A role phrase
# is matched as a prefix of the role text, longest phrase first, so
# "Managing Director" wins over "Director" and "Head of Engineering"
# wins over "Head". Nothing outside this list is ever treated as a
# role, so no keyword list of topics or projects exists here.
ROLE_VOCABULARY: tuple[str, ...] = (
    "chief executive officer",
    "managing director",
    "executive director",
    "co-founder",
    "cofounder",
    "chairperson",
    "chairman",
    "president",
    "director",
    "founder",
    "manager",
    "head of",
    "principal",
    "partner",
    "engineer",
    "consultant",
    "officer",
    "chair",
    "head",
    "lead",
    "administrator",
    "secretary",
    "treasurer",
    "coordinator",
)

#: Titles stripped from the front of a name before validation.
#: Compared against the first word lowercased with trailing dots removed.
_NAME_TITLES = ("dr", "mr", "mrs", "ms", "miss", "prof", "engr")

_NAME_WORD_RE = re.compile(r"^[A-Z][a-zA-Z'’]*\.?$")
_NAME_INITIAL_RE = re.compile(r"^[A-Z]\.$")


def normalize_entity_name(name: str) -> str:
    """Canonical name: leading article stripped, whitespace collapsed."""
    return re.sub(r"\s+", " ", strip_leading_article(name)).strip()


def _role_phrase(role_text: str) -> str | None:
    """Longest vocabulary role phrase that starts the role text."""
    lowered = role_text.strip().lower()
    best: str | None = None
    for phrase in ROLE_VOCABULARY:
        if lowered.startswith(phrase):
            if best is None or len(phrase) > len(best):
                best = phrase
    return best


def _valid_name(name: str) -> str | None:
    """Return the cleaned name when it looks like a person's name."""
    words = [w for w in re.split(r"\s+", name.strip()) if w]
    while words and words[0].lower().rstrip(".") in _NAME_TITLES:
        words.pop(0)
    if not words or len(words) > 4:
        return None
    for word in words:
        if not (_NAME_WORD_RE.match(word) or _NAME_INITIAL_RE.match(word)):
            return None
    cleaned = " ".join(words)
    if cleaned.lower() in ROLE_VOCABULARY:
        return None
    return cleaned


def _clean_line(line: str) -> str:
    """Strip Markdown list markers, bold markers and heading marks."""
    text = line.strip()
    text = re.sub(r"^(?:[-*+]|\d+[.)])\s+", "", text)
    text = text.replace("**", "").replace("__", "")
    text = re.sub(r"^#+\s+", "", text)
    return text.strip()


def extract_structured_entities(text: str) -> list[dict[str, Any]]:
    """PERSON entities with roles from team-page structure.

    Lines of the form "Name, Role", "Name - Role" or "Role: Name",
    where the role starts with a phrase from the closed vocabulary.
    Pure structure parsing, no network call. Returns a list of
    {"name", "label": "PERSON", "role", "source": "structure"}.
    """
    found: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for raw_line in (text or "").splitlines():
        line = _clean_line(raw_line)
        if not line or len(line) > 120:
            continue
        name: str | None = None
        role_text: str | None = None
        if "," in line:
            left, right = line.split(",", 1)
            name = _valid_name(left)
            role_text = right.strip()
        elif " - " in line:
            left, right = line.split(" - ", 1)
            name = _valid_name(left)
            role_text = right.strip()
        elif ":" in line:
            left, right = line.split(":", 1)
            if _role_phrase(left.strip()):
                name = _valid_name(right)
                role_text = left.strip()
        if not name or not role_text:
            continue
        role = _role_phrase(role_text)
        if not role:
            continue
        key = (name.lower(), role)
        if key in seen:
            continue
        seen.add(key)
        found.append(
            {
                "name": name,
                "label": "PERSON",
                "role": role_text.strip(),
                "source": "structure",
            }
        )
    return found


async def extract_named_entities(
    client: EmbeddingClient, text: str
) -> list[dict[str, Any]]:
    """PERSON/ORG names from the small NER model, capped input.

    The model returns one span per occurrence, so a name repeated in
    the page text comes back several times. Duplicates are dropped
    here, first occurrence kept: the mentions table holds one row per
    (entity, chunk) pair, so a repeated name would otherwise fail the
    store with a unique constraint violation.
    """
    if not text or not text.strip():
        return []
    data = await client.extract_names(text[:NER_MAX_CHARS])
    names = []
    seen: set[tuple[str, str]] = set()
    for item in data:
        label = str(item.get("label", ""))
        if label not in ("PERSON", "ORG"):
            continue
        name = normalize_entity_name(str(item.get("text", "")))
        if not name:
            continue
        key = (name.lower(), label)
        if key in seen:
            continue
        seen.add(key)
        names.append(
            {
                "name": name,
                "label": label,
                "role": "",
                "source": "ner",
            }
        )
    return names


def _name_pattern(name: str) -> re.Pattern[str] | None:
    """Word-boundary pattern for a name, flexible on whitespace."""
    words = [w for w in re.split(r"\s+", name.strip()) if w]
    if not words:
        return None
    try:
        return re.compile(
            r"\b" + r"\s+".join(re.escape(w) for w in words) + r"\b",
            re.IGNORECASE,
        )
    except re.error:
        return None


def link_entities_to_chunks(
    entities: list[dict[str, Any]], chunks: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Mentions: each entity linked to the chunks that name it.

    ``chunks`` is a list of {"id", "text"}. A chunk mentions an entity
    when the entity name appears in the chunk text as a whole word
    phrase, case-insensitive. Returns {"entity_name", "entity_label",
    "chunk_id"} rows, one per entity per chunk. The same entity may
    arrive twice (NER and structure both name it), so rows are
    deduped on (entity, chunk): the mentions table holds one row per
    (entity, chunk) pair, and a second row would fail the store with
    a unique constraint violation.
    """
    mentions: list[dict[str, Any]] = []
    seen: set[tuple[str, str, int]] = set()
    for entity in entities:
        name = str(entity.get("name", "") or "")
        if len(name) < 3:
            continue
        pattern = _name_pattern(name)
        if pattern is None:
            continue
        for chunk in chunks:
            if pattern.search(str(chunk.get("text", "") or "")):
                key = (
                    normalize_entity_name(name).lower(),
                    str(entity.get("label", "")),
                    int(chunk["id"]),
                )
                if key in seen:
                    continue
                seen.add(key)
                mentions.append(
                    {
                        "entity_name": name,
                        "entity_label": str(entity.get("label", "")),
                        "chunk_id": int(chunk["id"]),
                    }
                )
    return mentions


async def _resolve_entity_ids(
    session, crawl_id, entities: list[dict[str, Any]]
) -> dict[tuple[str, str], int]:
    """Get-or-create entity rows, keyed by (lower name, label)."""
    resolved: dict[tuple[str, str], int] = {}
    for entity in entities:
        name = normalize_entity_name(str(entity.get("name", "")))
        label = str(entity.get("label", ""))
        if not name or label not in ("PERSON", "ORG"):
            continue
        key = (name.lower(), label)
        if key in resolved:
            continue
        row = (
            await session.execute(
                select(GraphEntity).where(
                    GraphEntity.crawl_id == crawl_id,
                    func.lower(GraphEntity.name) == key[0],
                    GraphEntity.label == label,
                )
            )
        ).scalar_one_or_none()
        if row is None:
            row = GraphEntity(
                crawl_id=crawl_id,
                name=name,
                label=label,
                source=str(entity.get("source", "ner")),
            )
            session.add(row)
            await session.flush()
        resolved[key] = int(row.id)
    return resolved


async def store_page_entities(
    session,
    crawl_id,
    page_id: int,
    entities: list[dict[str, Any]],
    mentions: list[dict[str, Any]],
    role_edges: list[dict[str, Any]],
) -> dict[str, int]:
    """Rebuild one page's graph rows in the caller's transaction.

    ``entities`` is the page's extracted entities, ``mentions`` the
    entity-to-chunk links with resolved entity ids, ``role_edges``
    the has_role edges with resolved entity ids. The page's old
    mentions and has_role edges are deleted first, then the new rows
    are written. Co-occurrence edges are recomputed for the whole
    crawl from the mentions table, so their weight is always the true
    shared-chunk total. Mention counts are recomputed and entities
    with no mentions left are removed. Returns counts of entities,
    mentions and edges written for this page.
    """
    resolved = await _resolve_entity_ids(session, crawl_id, entities)

    await session.execute(
        delete(GraphEntityMention).where(
            GraphEntityMention.crawl_id == crawl_id,
            GraphEntityMention.page_id == page_id,
        )
    )
    await session.execute(
        delete(GraphEdge).where(
            GraphEdge.crawl_id == crawl_id,
            GraphEdge.page_id == page_id,
            GraphEdge.relation == "has_role",
        )
    )

    mention_rows = 0
    for mention in mentions:
        entity_id = resolved.get(
            (
                normalize_entity_name(str(mention.get("entity_name", ""))).lower(),
                str(mention.get("entity_label", "")),
            )
        )
        if entity_id is None:
            continue
        session.add(
            GraphEntityMention(
                entity_id=entity_id,
                crawl_id=crawl_id,
                page_id=page_id,
                chunk_id=int(mention["chunk_id"]),
            )
        )
        mention_rows += 1

    edge_rows = 0
    for edge in role_edges:
        source_id = resolved.get(
            (
                normalize_entity_name(str(edge.get("source_name", ""))).lower(),
                str(edge.get("source_label", "PERSON")),
            )
        )
        target_id = resolved.get(
            (
                normalize_entity_name(str(edge.get("target_name", ""))).lower(),
                str(edge.get("target_label", "ORG")),
            )
        )
        if source_id is None or target_id is None or source_id == target_id:
            continue
        session.add(
            GraphEdge(
                crawl_id=crawl_id,
                source_entity_id=source_id,
                target_entity_id=target_id,
                relation="has_role",
                role=str(edge.get("role", "") or ""),
                weight=1,
                chunk_id=int(edge["chunk_id"]) if edge.get("chunk_id") else None,
                page_id=page_id,
            )
        )
        edge_rows += 1

    await session.flush()

    # Co-occurrence edges are derived, not stored per page: rebuild
    # them for the whole crawl from the mentions table.
    await session.execute(
        delete(GraphEdge).where(
            GraphEdge.crawl_id == crawl_id,
            GraphEdge.relation == "co_occurs",
        )
    )
    await session.execute(
        text(
            """
            INSERT INTO public.graph_edges
                (crawl_id, source_entity_id, target_entity_id,
                 relation, role, weight, chunk_id, page_id)
            SELECT m1.crawl_id,
                   LEAST(m1.entity_id, m2.entity_id),
                   GREATEST(m1.entity_id, m2.entity_id),
                   'co_occurs', '', COUNT(DISTINCT m1.chunk_id),
                   MIN(m1.chunk_id), MIN(m1.page_id)
            FROM public.graph_entity_mentions m1
            JOIN public.graph_entity_mentions m2
              ON m2.chunk_id = m1.chunk_id
             AND m2.entity_id > m1.entity_id
            WHERE m1.crawl_id = :crawl_id
            GROUP BY m1.crawl_id,
                     LEAST(m1.entity_id, m2.entity_id),
                     GREATEST(m1.entity_id, m2.entity_id)
            """
        ),
        {"crawl_id": crawl_id},
    )

    await session.execute(
        text(
            """
            UPDATE public.graph_entities e
            SET mention_count = (
                SELECT COUNT(*) FROM public.graph_entity_mentions m
                WHERE m.entity_id = e.id
            )
            WHERE e.crawl_id = :crawl_id
            """
        ),
        {"crawl_id": crawl_id},
    )
    await session.execute(
        delete(GraphEntity).where(
            GraphEntity.crawl_id == crawl_id,
            GraphEntity.mention_count == 0,
        )
    )
    return {
        "entities": len(resolved),
        "mentions": mention_rows,
        "role_edges": edge_rows,
    }


def build_role_edges(
    entities: list[dict[str, Any]],
    mentions: list[dict[str, Any]],
    page_org: str | None,
) -> list[dict[str, Any]]:
    """has_role edges: a PERSON with a role links to the page org.

    One edge per person, org and role. The same person may be
    mentioned in several chunks, so edges are deduped on (person,
    org, role): the edges table holds one row per (crawl, source,
    target, relation, role), and a second row for another chunk
    would fail the store with a unique constraint violation. The
    first chunk where the person is mentioned is kept as evidence.
    """
    role_edges: list[dict[str, Any]] = []
    if not page_org:
        return role_edges
    role_by_person: dict[str, dict[str, Any]] = {}
    for entity in entities:
        if entity.get("label") == "PERSON" and entity.get("role"):
            key = normalize_entity_name(str(entity["name"])).lower()
            role_by_person.setdefault(key, entity)
    seen: set[tuple[str, str, str]] = set()
    for mention in mentions:
        if mention["entity_label"] != "PERSON":
            continue
        key = normalize_entity_name(str(mention["entity_name"])).lower()
        entity = role_by_person.get(key)
        if entity is None:
            continue
        edge_key = (
            key,
            normalize_entity_name(page_org).lower(),
            str(entity.get("role", "") or ""),
        )
        if edge_key in seen:
            continue
        seen.add(edge_key)
        role_edges.append(
            {
                "source_name": str(mention["entity_name"]),
                "source_label": "PERSON",
                "target_name": page_org,
                "target_label": "ORG",
                "role": str(entity.get("role", "") or ""),
                "chunk_id": int(mention["chunk_id"]),
            }
        )
    return role_edges


async def extract_page_entities(
    session_factory,
    crawl_id,
    canonical_url: str,
    embed_client: EmbeddingClient | None = None,
    acquire_token=None,
) -> dict[str, Any]:
    """Extract and store one page's entities. Best effort, never raises.

    Loads the page and its current chunks, runs NER over the page
    search text (one request, capped) and structure parsing over the
    chunk texts, links entities to chunks, builds has_role edges to
    the most-mentioned ORG on the page, and rebuilds the page's graph
    rows. ``acquire_token`` is an async callable that takes one rate
    token before the NER request; when None no token is taken. Returns
    a summary dict, or {"status": "skipped"} when the page has no
    chunks. Any failure returns {"status": "failed", "error": ...}
    instead of raising, so the caller (embed worker or backfill) never
    fails its own job over entity extraction.
    """
    from app.api.deps import resolve_crawl_uuid

    crawl_uuid = resolve_crawl_uuid(crawl_id)
    try:
        async with session_factory() as session:
            page = (
                await session.execute(
                    select(Page).where(
                        Page.crawl_id == crawl_uuid,
                        Page.canonical_url == canonical_url,
                    )
                )
            ).scalar_one_or_none()
            if page is None:
                return {"status": "skipped", "reason": "page not persisted"}
            page_id = int(page.id)
            search_text = str(page.search_text or "")
            rows = (
                await session.execute(
                    select(PageChunk)
                    .where(
                        PageChunk.page_id == page_id,
                        PageChunk.chunker_version == CHUNKER_VERSION,
                    )
                    .order_by(PageChunk.chunk_index)
                )
            ).scalars().all()
            chunks = [
                {"id": int(row.id), "text": str(row.text)} for row in rows
            ]
        if not chunks:
            return {"status": "skipped", "reason": "no chunks"}

        entities: list[dict[str, Any]] = []
        if search_text.strip() and embed_client is not None:
            try:
                if acquire_token is not None:
                    await acquire_token()
                entities.extend(
                    await extract_named_entities(embed_client, search_text)
                )
            except (EmbeddingError, Exception) as exc:  # noqa: BLE001 - NER failure must not fail extraction
                log.warning(
                    "[GRAPH] NER failed for %s, structure only: %s",
                    canonical_url,
                    exc,
                )
        for chunk in chunks:
            entities.extend(extract_structured_entities(chunk["text"]))

        if not entities:
            return {"status": "skipped", "reason": "no entities found"}

        mentions = link_entities_to_chunks(entities, chunks)

        # The org for has_role edges is the most-mentioned ORG on this
        # page. Structured PERSON entities with a role link to it.
        org_counts: dict[str, int] = {}
        for mention in mentions:
            if mention["entity_label"] == "ORG":
                org_counts[mention["entity_name"]] = (
                    org_counts.get(mention["entity_name"], 0) + 1
                )
        page_org = (
            max(org_counts, key=lambda name: org_counts[name])
            if org_counts
            else None
        )
        role_edges = build_role_edges(entities, mentions, page_org)

        async with session_factory() as session:
            async with session.begin():
                counts = await store_page_entities(
                    session, crawl_uuid, page_id, entities, mentions, role_edges
                )
        return {"status": "stored", "page_id": page_id, **counts}
    except Exception as exc:  # noqa: BLE001 - extraction never raises to the caller
        log.warning(
            "[GRAPH] Entity extraction failed for %s: %s",
            canonical_url,
            exc,
        )
        return {"status": "failed", "error": type(exc).__name__}
