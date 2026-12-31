"""Multi-hop reasoning for the query layer.

POST /api/crawls/{crawl_id}/ask with ``multi_hop: true`` answers a
compound question by bounded decomposition, with an LLM call only to
split the question. The question is split into sub-questions (at most
3 hops), each sub-question is routed and retrieved on its own with a
fixed chunk budget, each gets its own coverage check, and the answer
is the per-hop answers joined, with a citation per claim. The LLM
never writes the answer: the answer comes only from the retrieved
chunks and the entity graph. Enrichment on demand (Stage 5) rewrites
a sub-question into a short search query with the LLM when its first
retrieval pass does not cover it, and retrieves once more with the
rewritten query; the answer still comes only from the retrieved
chunks.

A sub-question about people or roles also takes a graph hop: it
follows the Stage 4 entity graph (PERSON nodes with has_role edges
to an ORG) and cites the chunk the role was read from. That is the
hop that answers "who are the key decision makers" from the graph
rather than from a single retrieved chunk. When the graph has no
such people, the hop falls back to its retrieval evidence only.

The splitting is done by the LLM, never by a rule. A regex split was
tried first and John rejected it outright: it is a prototype that
works as a demo and fails in the real world, the same failure he saw
with regex intent routing in the ZIT assistant. There is no regex
split anywhere in this path. When the LLM is not configured, the call
fails, or the reply is not a usable list, the whole question is one
sub-question (single-hop, the Phase 3 behaviour).

Fixed gates, explicit and never tuned per question:
- MAX_HOPS is 3 sub-questions.
- MULTI_HOP_CHUNK_BUDGET is 5 chunks per hop, so at most 15 chunks
  of evidence in total.
- The coverage gate is the same as the ask endpoint: a reranked top
  chunk covers the sub-question when its cross-encoder score is
  above the threshold (RERANK_RELEVANCE_THRESHOLD, code default
  -4.0); in BM25-only mode any returned chunk counts.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app import reason_codes
from app.api.routes.retrieval import run_retrieval
from app.ask_core import (
    NOT_STATED_ANSWER,
    _answer_text,
    _covers,
    _evidence,
    _named_entities,
    _route_for,
)
from app.enrichment import try_enriched_retrieval
from app.graph_entities import ROLE_VOCABULARY
from app.llm_client import LLMClient, LLMError, get_llm_client
from app.models.schema import GraphEdge, GraphEntity, Page, PageChunk
from app.tracing import current_trace_id, trace_span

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


# The instruction given to the LLM for splitting. It asks for a JSON
# array only, so the reply can be parsed without guessing. The LLM
# reads the question and decides the split; no rule here touches it.
DECOMPOSE_SYSTEM_PROMPT = (
    "You split a compound question into the separate sub-questions it "
    "asks, so each can be answered on its own. Return ONLY a JSON "
    "array of strings, at most 3 items, in the order the parts appear "
    "in the question. Return nothing else, no explanation, no "
    "markdown. If the question asks only one thing, return an array "
    "with that one question."
)


def _parse_sub_questions(reply: str) -> list[str] | None:
    """Parse the LLM reply into sub-questions, or None when unusable.

    Accepts a bare JSON array, or one wrapped in a markdown code
    fence. Anything else, an empty list, or a list with no usable
    strings returns None, and the caller falls back to single-hop.
    """
    text = (reply or "").strip()
    if not text:
        return None
    if text.startswith("```"):
        lines = text.splitlines()
        lines = [line for line in lines if not line.strip().startswith("```")]
        text = "\n".join(lines).strip()
    parsed: Any = None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        start = text.find("[")
        end = text.rfind("]")
        if start >= 0 and end > start:
            try:
                parsed = json.loads(text[start : end + 1])
            except json.JSONDecodeError:
                return None
        else:
            return None
    if not isinstance(parsed, list):
        return None
    items = [str(item).strip() for item in parsed if str(item).strip()]
    if not items:
        return None
    seen: set[str] = set()
    unique: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            unique.append(item)
    return unique[:MAX_HOPS]


async def decompose_question(
    question: str, llm_client: LLMClient | None = None
) -> list[str]:
    """Split a compound question into sub-questions with the LLM.

    The LLM does the splitting, not a rule: it reads the question and
    returns the separate sub-questions it asks, at most MAX_HOPS.
    When the LLM is not configured, the call fails, or the reply is
    not a usable list, the whole question is one sub-question
    (single-hop, the Phase 3 behaviour). There is no regex split
    anywhere in this path. An empty question returns no hops.
    """
    if not (question or "").strip():
        return []
    client = llm_client or get_llm_client()
    if not client.configured:
        log.warning(
            "[MULTI_HOP] LLM not configured, single-hop for question."
        )
        return [question]
    try:
        with trace_span("multi_hop.decompose"):
            reply = await client.complete(
                [
                    {"role": "system", "content": DECOMPOSE_SYSTEM_PROMPT},
                    {"role": "user", "content": question},
                ],
                temperature=0.0,
                max_tokens=256,
                purpose="decompose",
            )
    except LLMError as exc:
        log.warning(
            "[MULTI_HOP] LLM decomposition failed, single-hop: %s", exc
        )
        return [question]
    sub_questions = _parse_sub_questions(reply)
    if sub_questions is None:
        log.warning(
            "[MULTI_HOP] LLM reply was not a usable list, single-hop."
        )
        return [question]
    log.info(
        "[MULTI_HOP] Split into %d sub-question(s).", len(sub_questions)
    )
    return sub_questions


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
                # The column key in the table is "metadata" (the DB
                # column name), not "metadata_" (the Python attribute
                # name). page.c.metadata_ raises AttributeError.
                page.c["metadata"],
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
    llm_client: LLMClient | None = None,
    site_name: str | None = None,
) -> dict[str, Any]:
    """Answer a question by bounded decomposition, traced.

    One span for the multi-hop layer, so the decomposition, per-hop
    retrieval, enrichment and graph hop spans nest under it in the
    request trace. The implementation lives in _run_multi_hop.
    """
    with trace_span("multi_hop", {"crawl_id": str(crawl_uuid)}):
        return await _run_multi_hop(
            db, crawl_uuid, question, limit, use_reranker, llm_client, site_name
        )


async def _run_multi_hop(
    db: AsyncSession,
    crawl_uuid,
    question: str,
    limit: int,
    use_reranker: bool = True,
    llm_client: LLMClient | None = None,
    site_name: str | None = None,
) -> dict[str, Any]:
    """Answer a question by bounded decomposition into at most 3 hops.

    The LLM splits the question into sub-questions; when it cannot,
    the whole question is one hop (single-hop, the Phase 3
    behaviour). Each sub-question is routed and retrieved with the
    per-hop chunk budget and its own coverage check. A people or role
    sub-question also takes a graph hop over the entity graph. The
    response carries one hop per sub-question, each with its own
    verdict, answer and evidence, plus the combined answer and
    evidence. It also carries llm_status, so a rate-limited LLM is
    explicit (rate_limited with the retry-after) and never a silent
    fallback to single-hop. Each hop and the top-level response carry
    a reason when a leg failed or a hop was not answered, naming the
    structured reason code, so a failure explains itself without
    reading the trace. When a site name is given it is passed
    to the enrichment rewrite, so a hop that does not cover may be
    retried with a query naming the site being asked about; without
    one the rewrite behaves as before.
    """
    client = llm_client or get_llm_client()
    sub_questions = await decompose_question(question, client)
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

        # Enrichment on demand (Stage 5): a hop with no covering
        # evidence retries once with an LLM-rewritten query. The
        # answer still comes from the retrieved chunks only. The
        # enrichment builds its own client from configuration; the
        # decomposition client is not reused here. The site name is
        # passed through, so the rewritten query may name the site.
        enriched = False
        enriched_query = None
        if not covered:
            enriched_retrieval, enriched_query = await try_enriched_retrieval(
                db,
                crawl_uuid,
                sub_question,
                MULTI_HOP_CHUNK_BUDGET,
                use_reranker,
                site_name=site_name,
            )
            if enriched_retrieval is not None:
                retrieval = enriched_retrieval
                covered = True
                enriched = True

        evidence = _evidence(retrieval)
        answer = _answer_text(retrieval, covered)

        # Graph hop: a people or role sub-question also follows the
        # entity graph. Its people are claims with citations, and
        # they are added to this hop's evidence.
        graph_people_rows: list[dict[str, Any]] = []
        graph_failed = False
        if is_people_role_question(sub_question, entities):
            try:
                with trace_span(
                    "multi_hop.graph", {"crawl_id": str(crawl_uuid)}
                ):
                    graph_people_rows = await graph_people(
                        db, crawl_uuid, MULTI_HOP_CHUNK_BUDGET
                    )
            except Exception as exc:  # noqa: BLE001 - a graph failure must not fail the hop
                log.warning(
                    "[MULTI_HOP] Graph hop failed for crawl %s: %s: %s",
                    str(crawl_uuid),
                    type(exc).__name__,
                    exc,
                )
                graph_failed = True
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

        # The reason this hop is the way it is, when something
        # failed. A request-time leg failure comes first, because it
        # may have changed the outcome; then a failed graph hop; then
        # not_covered when nothing covered the sub-question. A
        # configuration state (embedding_unconfigured) is not
        # propagated. An answered hop with no leg failure carries no
        # reason.
        hop_reason: dict[str, str] | None = None
        hop_retrieval_reason = retrieval.get("reason")
        if reason_codes.is_leg_failure(hop_retrieval_reason):
            hop_reason = hop_retrieval_reason
        elif graph_failed:
            hop_reason = reason_codes.reason(
                reason_codes.GRAPH_HOP_FAILED,
                "Graph hop failed, the hop fell back to retrieval "
                "evidence only.",
            )
        elif not covered:
            hop_reason = reason_codes.reason(
                reason_codes.NOT_COVERED,
                "No retrieved chunk scored above the coverage threshold.",
            )
        hop: dict[str, Any] = {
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
            "enriched": enriched,
            "enriched_query": enriched_query,
            "graph_people": [
                {
                    "person": row.get("person"),
                    "role": row.get("role"),
                    "org": row.get("org"),
                }
                for row in graph_people_rows
            ],
        }
        if hop_reason is not None:
            hop["reason"] = hop_reason
        hops.append(hop)

    answered_hops = sum(1 for hop in hops if hop["answered"])
    if answered_hops == len(hops) and hops:
        verdict = "answered"
    elif answered_hops > 0:
        verdict = "partial"
    else:
        verdict = "not_stated"

    combined_answer = "\n\n".join(hop["answer"] for hop in hops)
    # The reason the response is the way it is, when something
    # failed. An LLM failure comes first, because a failed split
    # degrades the whole question to single-hop; then the first hop
    # reason, which names the leg that failed or the uncovered hop.
    # An answered response with no leg failure carries no reason.
    llm_reason = reason_codes.for_llm_status(
        getattr(client, "last_llm_status", {"status": "ok"})
    )
    hop_reasons = [
        hop["reason"] for hop in hops if hop.get("reason") is not None
    ]
    top_reason = llm_reason if llm_reason is not None else (
        hop_reasons[0] if hop_reasons else None
    )
    response: dict[str, Any] = {
        "question": question,
        "crawl_id": str(crawl_uuid),
        "trace_id": current_trace_id(),
        "multi_hop": True,
        "route": "multi_hop",
        "named_entities": all_entities,
        "hops": hops,
        "answered": answered_hops > 0,
        "verdict": verdict,
        "answer": combined_answer,
        "evidence": combined_evidence,
        "enriched": any(hop["enriched"] for hop in hops),
        "retrieval_mode": (
            "hybrid" if "hybrid" in retrieval_modes else "bm25_only"
        ),
        "embeddings_available": embeddings_any,
        "reranked": reranked_any,
        "llm_status": getattr(
            client, "last_llm_status", {"status": "ok"}
        ),
    }
    if top_reason is not None:
        response["reason"] = top_reason
    return response
