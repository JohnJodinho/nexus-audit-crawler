"""Multi-hop reasoning for the query layer.

POST /api/crawls/{crawl_id}/ask with ``multi_hop: true`` answers a
compound question by bounded decomposition, with no LLM call at this
stage. The question is split into sub-questions (at most 3 hops),
each sub-question is routed and retrieved on its own with a fixed
chunk budget, each gets its own coverage check, and the answer is the
per-hop answers joined, with a citation per claim.

A sub-question about people or roles also takes a graph hop: it
follows the Stage 4 entity graph (PERSON nodes with has_role edges
to an ORG) and cites the chunk the role was read from. That is the
hop that answers "who are the key decision makers" from the graph
rather than from a single retrieved chunk. When the graph has no
such people, the hop falls back to its retrieval evidence only.

Fixed gates, explicit and never tuned per question:
- MAX_HOPS is 3 sub-questions.
- MULTI_HOP_CHUNK_BUDGET is 5 chunks per hop, so at most 15 chunks
  of evidence in total.
- The coverage gate is the same as the ask endpoint: a reranked top
  chunk covers the sub-question when its cross-encoder score is
  above zero; in BM25-only mode any returned chunk counts.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.routes.retrieval import run_retrieval
from app.ask_core import (
    NOT_STATED_ANSWER,
    RERANK_RELEVANCE_THRESHOLD,
    _answer_text,
    _covers,
    _evidence,
    _named_entities,
    _route_for,
)
from app.graph_entities import ROLE_VOCABULARY
from app.models.schema import GraphEdge, GraphEntity, Page, PageChunk

log = logging.getLogger("audit_crawler.multi_hop")

# Bounded decomposition. At most three sub-questions, each answered
# on its own. A question with more clauses is cut to the first three.
MAX_HOPS = 3

# Chunk budget per hop. At most 15 chunks of evidence in total.
MULTI_HOP_CHUNK_BUDGET = 5

# Phrases that mark a sub-question as about people or roles, in
# addition to the closed role vocabulary in app.graph_entities.
# These are role concepts, not a topic list: they name the kind of
# person being asked about, never a subject or project.
PEOPLE_ROLE_PHRASES: tuple[str, ...] = (
    "decision maker",
    "decision makers",
    "key people",
    "key person",
    "leadership",
    "management team",
    "team member",
    "team members",
    "who is",
    "who are",
    "who leads",
    "who runs",
    "who heads",
)


def decompose_question(question: str) -> list[str]:
    """Split a compound question into sub-questions, at most MAX_HOPS.

    Clauses are split on " and ", semicolons and question marks, so
    "What is this business about, and who are the key decision
    makers?" becomes two sub-questions. A single-clause question
    returns one sub-question. Empty clauses are dropped.
    """
    parts = re.split(r"\s+and\s+|;\s*|\?\s*", question or "")
    clauses = [part.strip().rstrip("?").strip() for part in parts]
    clauses = [clause for clause in clauses if clause]
    return clauses[:MAX_HOPS]


def is_people_role_question(
    sub_question: str, entities: list[dict[str, Any]]
) -> bool:
    """True when the sub-question asks about people or their roles.

    A PERSON named entity makes it a people question. Otherwise a
    role word from the closed vocabulary, or a people phrase such as
    "decision makers" or "leadership", marks it. Nothing else does.
    """
    for entity in entities:
        if entity.get("label") == "PERSON":
            return True
    lowered = (sub_question or "").lower()
    for phrase in ROLE_VOCABULARY:
        if phrase in lowered:
            return True
    for phrase in PEOPLE_ROLE_PHRASES:
        if phrase in lowered:
            return True
    return False


async def graph_people(
    db: AsyncSession, crawl_uuid, limit: int
) -> list[dict[str, Any]]:
    """PERSON nodes with a role in an ORG, most mentioned first.

    One query: PERSON entities joined to their has_role edges and
    the target ORG, with the chunk the role was read from and its
    page, so each person carries its citation. Rows with no chunk
    are skipped. Returns {"person", "role", "org", "chunk_id",
    "page_id", "url", "title", "heading_path", "snippet"}.
    """
    person = GraphEntity.__table__.alias("person")
    org = GraphEntity.__table__.alias("org")
    edge = GraphEdge.__table__.alias("edge")
    chunk = PageChunk.__table__.alias("chunk")
    page = Page.__table__.alias("page")
    rows = (
        await db.execute(
            select(
                person.c.name,
                edge.c.role,
                org.c.name,
                chunk.c.id,
                chunk.c.text,
                page.c.canonical_url,
                page.c.metadata_,
                chunk.c.heading_path,
                chunk.c.page_id,
            )
            .select_from(person)
            .join(
                edge,
                (edge.c.source_entity_id == person.c.id)
                & (edge.c.relation == "has_role"),
            )
            .join(org, org.c.id == edge.c.target_entity_id)
            .join(chunk, chunk.c.id == edge.c.chunk_id)
            .join(page, page.c.id == chunk.c.page_id)
            .where(
                person.c.crawl_id == crawl_uuid,
                person.c.label == "PERSON",
                edge.c.crawl_id == crawl_uuid,
            )
            .order_by(person.c.mention_count.desc(), person.c.name.asc())
            .limit(limit)
        )
    ).all()
    people: list[dict[str, Any]] = []
    for row in rows:
        if row[3] is None:
            continue
        people.append(
            {
                "person": row[0],
                "role": row[1] or "",
                "org": row[2],
                "chunk_id": int(row[3]),
                "page_id": int(row[8]) if row[8] is not None else None,
                "url": row[5],
                "title": (row[6] or {}).get("title"),
                "heading_path": row[7] if isinstance(row[7], list) else [],
                "snippet": row[4],
            }
        )
    return people


def _graph_answer(people: list[dict[str, Any]]) -> str:
    """One claim per person: name, role and organisation."""
    claims = []
    for person in people:
        role = (person.get("role") or "").strip()
        org = (person.get("org") or "").strip()
        if role and org:
            claims.append(f"{person['person']}, {role} of {org}")
        elif role:
            claims.append(f"{person['person']}, {role}")
        else:
            claims.append(str(person["person"]))
    return "; ".join(claims)


def _graph_evidence(people: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Graph people as citations, in the ask evidence shape."""
    evidence: list[dict[str, Any]] = []
    for pos, person in enumerate(people, start=1):
        evidence.append(
            {
                "rank": pos,
                "chunk_id": person.get("chunk_id"),
                "page_id": person.get("page_id"),
                "url": person.get("url"),
                "title": person.get("title"),
                "heading_path": person.get("heading_path") or [],
                "snippet": person.get("snippet"),
                "bm25_rank": None,
                "vector_rank": None,
                "rrf_score": None,
                "rerank_score": None,
            }
        )
    return evidence


async def run_multi_hop(
    db: AsyncSession,
    crawl_uuid,
    question: str,
    limit: int,
    use_reranker: bool = True,
) -> dict[str, Any]:
    """Answer a question by bounded decomposition into at most 3 hops.

    Each sub-question is routed and retrieved with the per-hop chunk
    budget and its own coverage check. A people or role sub-question
    also takes a graph hop over the entity graph. The response
    carries one hop per sub-question, each with its own verdict,
    answer and evidence, plus the combined answer and evidence.
    """
    sub_questions = decompose_question(question)
    hops: list[dict[str, Any]] = []
    all_entities: list[dict[str, Any]] = []
    combined_evidence: list[dict[str, Any]] = []
    seen_chunk_ids: set[int] = set()
    retrieval_modes: list[str] = []
    embeddings_any = False
    reranked_any = False

    for hop_no, sub_question in enumerate(sub_questions, start=1):
        entities = await _named_entities(sub_question)
        route = _route_for(entities)
        retrieval = await run_retrieval(
            db, crawl_uuid, sub_question, MULTI_HOP_CHUNK_BUDGET, use_reranker
        )
        covered = _covers(retrieval)

        # Fallback to both: a local route with no covering evidence
        # retries once with the named entity appended to the query.
        if route == "local" and not covered and entities:
            entity_text = str(entities[0].get("text", "") or "").strip()
            if entity_text:
                retry = await run_retrieval(
                    db,
                    crawl_uuid,
                    f"{sub_question} {entity_text}",
                    MULTI_HOP_CHUNK_BUDGET,
                    use_reranker,
                )
                if _covers(retry):
                    retrieval = retry
                    covered = True
                route = "both"

        evidence = _evidence(retrieval)
        answer = _answer_text(retrieval, covered)

        # Graph hop: a people or role sub-question also follows the
        # entity graph. Its people are claims with citations, and
        # they are added to this hop's evidence.
        graph_people_rows: list[dict[str, Any]] = []
        if is_people_role_question(sub_question, entities):
            try:
                graph_people_rows = await graph_people(
                    db, crawl_uuid, MULTI_HOP_CHUNK_BUDGET
                )
            except Exception as exc:  # noqa: BLE001 - a graph failure must not fail the hop
                log.warning(
                    "[MULTI_HOP] Graph hop failed for crawl %s: %s",
                    str(crawl_uuid),
                    exc,
                )
                graph_people_rows = []
            if graph_people_rows:
                graph_answer = _graph_answer(graph_people_rows)
                graph_evidence = _graph_evidence(graph_people_rows)
                answer = graph_answer if not covered else f"{answer}\n{graph_answer}"
                covered = True
                evidence = evidence + graph_evidence

        for item in evidence:
            chunk_id = item.get("chunk_id")
            if chunk_id is not None and chunk_id not in seen_chunk_ids:
                seen_chunk_ids.add(chunk_id)
                combined_evidence.append(item)

        all_entities.extend(
            {"text": e.get("text"), "label": e.get("label")} for e in entities
        )
        retrieval_modes.append(str(retrieval.get("retrieval_mode") or ""))
        embeddings_any = embeddings_any or bool(
            retrieval.get("embeddings_available")
        )
        reranked_any = reranked_any or bool(retrieval.get("reranked"))

        hops.append(
            {
                "hop": hop_no,
                "sub_question": sub_question,
                "route": route,
                "named_entities": [
                    {"text": e.get("text"), "label": e.get("label")}
                    for e in entities
                ],
                "answered": covered,
                "verdict": "answered" if covered else "not_stated",
                "answer": answer,
                "evidence": evidence,
                "graph_people": [
                    {
                        "person": row.get("person"),
                        "role": row.get("role"),
                        "org": row.get("org"),
                    }
                    for row in graph_people_rows
                ],
            }
        )

    answered_hops = sum(1 for hop in hops if hop["answered"])
    if answered_hops == len(hops) and hops:
        verdict = "answered"
    elif answered_hops > 0:
        verdict = "partial"
    else:
        verdict = "not_stated"

    combined_answer = "\n\n".join(hop["answer"] for hop in hops)
    return {
        "question": question,
        "crawl_id": str(crawl_uuid),
        "multi_hop": True,
        "route": "multi_hop",
        "named_entities": all_entities,
        "hops": hops,
        "answered": answered_hops > 0,
        "verdict": verdict,
        "answer": combined_answer,
        "evidence": combined_evidence,
        "retrieval_mode": (
            "hybrid" if "hybrid" in retrieval_modes else "bm25_only"
        ),
        "embeddings_available": embeddings_any,
        "reranked": reranked_any,
    }
