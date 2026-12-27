"""One-off backfill of ``page_chunks`` from Appwrite Markdown blobs.

Fills chunks for pages crawled before migration 6 added the table, so
hybrid retrieval covers old crawls too. Each page's Markdown blob is
downloaded from Appwrite, chunked with the same frozen config the
persistence worker uses, and written as ``page_chunks`` rows in one
transaction per page.

This script is NOT run automatically and was NOT run as part of Phase 2.
It is a separate manual step after the Phase 2 PR merges and migration 6
has applied on deploy. Run it once, from a machine with ``DATABASE_URL``
and the Appwrite credentials configured:

    python scripts/backfill_chunks.py [--crawl-id <crawl_id>] [--limit N]

A page whose blob is missing or fails to download is skipped; one bad
page never fails the whole run. Re-running is safe: pages that already
have chunks at the current chunker version are skipped.

Embeddings are NOT filled by default: the worker stores chunks with a
NULL embedding, and retrieval degrades to BM25-only until vectors land.
Pass ``--embed`` to also embed each page's chunks through the embedding
service (BGE, batches of 8) and store the vectors. ``--embed`` needs
EMBEDDING_API_URL and EMBEDDING_API_KEY set, and a page whose embed
call fails keeps its chunks unembedded and is reported, not retried
here; re-run with ``--embed`` to pick it up.
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from sqlalchemy import delete, select

from app.chunking import CHUNKER_VERSION, chunk_markdown
from app.db.engine import close_engine, get_sessionmaker
from app.models.schema import Page, PageChunk
from app.storage.appwrite_client import storage_client


async def main() -> int:
    parser = argparse.ArgumentParser(
        description="Backfill page_chunks from Appwrite Markdown blobs."
    )
    parser.add_argument(
        "--crawl-id",
        default=None,
        help="Only backfill pages of this crawl (UUID or crawl alias).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Backfill at most this many pages (default: all).",
    )
    parser.add_argument(
        "--embed",
        action="store_true",
        help="Also embed chunks via the embedding service and store vectors.",
    )
    args = parser.parse_args()

    if not storage_client.is_configured:
        print("Appwrite storage is not configured; cannot download blobs.")
        return 2

    embed_client = None
    if args.embed:
        from app.embedding_client import embedding_configured, get_embedding_client

        if not embedding_configured():
            print(
                "Embedding service is not configured; set EMBEDDING_API_URL "
                "and EMBEDDING_API_KEY, or run without --embed."
            )
            return 2
        embed_client = get_embedding_client()

    session_factory = get_sessionmaker()
    try:
        async with session_factory() as session:
            stmt = select(Page).where(Page.markdown_file_id.is_not(None))
            if args.crawl_id:
                from app.api.deps import resolve_crawl_uuid

                stmt = stmt.where(
                    Page.crawl_id == resolve_crawl_uuid(args.crawl_id)
                )
            stmt = stmt.order_by(Page.id)
            if args.limit is not None:
                stmt = stmt.limit(args.limit)
            pages = (await session.execute(stmt)).scalars().all()

            print(f"pages to check: {len(pages)}")
            chunked = 0
            skipped = 0
            embedded_pages = 0
            embed_failed = 0
            for page in pages:
                already = (
                    await session.execute(
                        select(PageChunk.id)
                        .where(
                            PageChunk.page_id == page.id,
                            PageChunk.chunker_version == CHUNKER_VERSION,
                        )
                        .limit(1)
                    )
                ).scalar_one_or_none()
                if already is not None:
                    skipped += 1
                    continue
                try:
                    blob = await storage_client.download_bytes(page.markdown_file_id)
                except Exception as exc:  # noqa: BLE001 - one bad page must not stop the run
                    print(
                        f"SKIP page {page.id}: download failed for "
                        f"{page.markdown_file_id}: {exc}"
                    )
                    skipped += 1
                    continue
                title = ""
                if isinstance(page.metadata_, dict):
                    title = str(page.metadata_.get("title") or "")
                chunks = chunk_markdown(
                    blob.decode("utf-8", errors="replace"),
                    page_title=title,
                    page_url=page.canonical_url,
                )
                if not chunks:
                    print(f"SKIP page {page.id}: blob has no chunkable text.")
                    skipped += 1
                    continue
                await session.execute(
                    delete(PageChunk).where(PageChunk.page_id == page.id)
                )
                vectors: list[list[float]] | None = None
                if embed_client is not None:
                    try:
                        vectors = await embed_client.embed_documents(
                            [chunk.text for chunk in chunks]
                        )
                    except Exception as exc:  # noqa: BLE001 - keep chunks, report the page
                        print(f"EMBED FAILED page {page.id}: {exc}")
                        embed_failed += 1
                for chunk, vector in zip(
                    chunks,
                    vectors or [None] * len(chunks),
                ):
                    session.add(
                        PageChunk(
                            crawl_id=page.crawl_id,
                            page_id=page.id,
                            chunk_index=chunk.index,
                            chunker_version=CHUNKER_VERSION,
                            text=chunk.text,
                            heading_path=chunk.heading_path,
                            breadcrumb=chunk.breadcrumb or None,
                            token_count=chunk.token_count,
                            char_count=chunk.char_count,
                            start_offset=chunk.start_offset,
                            end_offset=chunk.end_offset,
                            embedding=vector,
                        )
                    )
                await session.commit()
                chunked += 1
                if vectors is not None:
                    embedded_pages += 1
    finally:
        await close_engine()

    print(
        f"chunked: {chunked}, skipped: {skipped}, "
        f"embedded: {embedded_pages}, embed_failed: {embed_failed}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
