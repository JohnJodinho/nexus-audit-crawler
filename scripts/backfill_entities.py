"""One-off backfill of the entity graph from existing chunks.

Fills ``graph_entities``, ``graph_entity_mentions`` and
``graph_edges`` for pages crawled before Stage 4 added the tables, so
the graph covers old crawls too. Each page's entities are extracted
from its search text (small-model NER, one request per page) and its
chunk texts (team-page structure parsing), linked to chunks, and
written in one transaction per page.

This script is NOT run automatically and was NOT run as part of
Stage 4. It is a separate manual step after the Stage 4 PR merges
and migration 7 has applied on deploy. Run it once, from a machine
with ``DATABASE_URL`` and the embedding service credentials configured:

    python scripts/backfill_entities.py --crawl-id <crawl_id> [--limit N]

A page whose NER call fails is stored with structure-only entities;
one bad page never fails the whole run. Re-running is safe: each
page's graph rows are rebuilt, and co-occurrence edges are
recomputed for the whole crawl from the mentions table.

NER is rate limited to one request per page with a short pause
between pages, staying under the service 60 requests a minute limit.
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from sqlalchemy import select

from app.api.deps import resolve_crawl_uuid
from app.db.engine import close_engine, get_sessionmaker
from app.embedding_client import embedding_configured, get_embedding_client
from app.graph_entities import extract_page_entities
from app.models.schema import Page

# Pause between pages: one NER request per page, so a 1.1 second
# pause keeps the run under the service 60 requests a minute limit.
PAGE_PAUSE_S = 1.1


async def main() -> int:
    parser = argparse.ArgumentParser(
        description="Backfill the entity graph from existing chunks."
    )
    parser.add_argument(
        "--crawl-id",
        required=True,
        help="Backfill the entity graph for this crawl (UUID or alias).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Backfill at most this many pages (default: all).",
    )
    args = parser.parse_args()

    if not embedding_configured():
        print(
            "Embedding service is not configured; NER needs "
            "EMBEDDING_API_URL and EMBEDDING_API_KEY. "
            "Structure-only extraction would still run, but the graph "
            "would miss NER entities, so refusing to run."
        )
        return 2

    crawl_uuid = resolve_crawl_uuid(args.crawl_id)
    session_factory = get_sessionmaker()
    client = get_embedding_client()
    try:
        async with session_factory() as session:
            page_rows = (
                await session.execute(
                    select(Page.canonical_url)
                    .where(Page.crawl_id == crawl_uuid)
                    .order_by(Page.id.asc())
                )
            ).scalars().all()
        urls = [str(url) for url in page_rows]
        if args.limit is not None:
            urls = urls[: args.limit]

        stored = 0
        skipped = 0
        failed = 0
        total_entities = 0
        total_mentions = 0
        for index, url in enumerate(urls):
            result = await extract_page_entities(
                session_factory, str(crawl_uuid), url, client
            )
            status = result.get("status")
            if status == "stored":
                stored += 1
                total_entities += int(result.get("entities", 0))
                total_mentions += int(result.get("mentions", 0))
            elif status == "skipped":
                skipped += 1
            else:
                failed += 1
                print(f"Page {url}: {result}")
            if index + 1 < len(urls):
                await asyncio.sleep(PAGE_PAUSE_S)

        print(
            f"Crawl {crawl_uuid}: {stored} page(s) stored, {skipped} "
            f"skipped, {failed} failed; {total_entities} entities and "
            f"{total_mentions} mentions written for these pages."
        )
        return 0 if failed == 0 else 1
    finally:
        await close_engine()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
