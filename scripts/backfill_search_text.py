"""One-off backfill of ``pages.search_text`` from Appwrite Markdown blobs.

Fills ``search_text`` for pages crawled before migration 5 added the
column, so full-text search covers old crawls too. Each page's Markdown
blob is downloaded from Appwrite, stripped to plain text with the same
function the persistence worker uses, and written back with a plain
``UPDATE``; the generated ``search_vector`` follows automatically.

This script is NOT run automatically and was NOT run as part of Phase 1.
It is a separate manual step after the Phase 1 PR merges and migration 5
has applied on deploy. Run it once, from a machine with ``DATABASE_URL``
and the Appwrite credentials configured:

    python scripts/backfill_search_text.py [--crawl-id <crawl_id>] [--limit N]

A page whose blob is missing or fails to download is skipped with its
``search_text`` left NULL; one bad page never fails the whole run.
Re-running is safe: pages that already have ``search_text`` are skipped.
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from sqlalchemy import select, update

from app.db.engine import close_engine, get_sessionmaker
from app.models.schema import Page
from app.search_text import markdown_to_search_text
from app.storage.appwrite_client import storage_client


async def main() -> int:
    parser = argparse.ArgumentParser(
        description="Backfill pages.search_text from Appwrite Markdown blobs."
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
    args = parser.parse_args()

    if not storage_client.is_configured:
        print("Appwrite storage is not configured; cannot download blobs.")
        return 2

    session_factory = get_sessionmaker()
    try:
        async with session_factory() as session:
            stmt = select(Page.id, Page.markdown_file_id).where(
                Page.markdown_file_id.is_not(None),
                Page.search_text.is_(None),
            )
            if args.crawl_id:
                from app.api.deps import resolve_crawl_uuid

                stmt = stmt.where(
                    Page.crawl_id == resolve_crawl_uuid(args.crawl_id)
                )
            stmt = stmt.order_by(Page.id)
            if args.limit is not None:
                stmt = stmt.limit(args.limit)
            rows = (await session.execute(stmt)).all()

            print(f"pages needing search_text: {len(rows)}")
            updated = 0
            skipped = 0
            for page_id, file_id in rows:
                try:
                    blob = await storage_client.download_bytes(file_id)
                except Exception as exc:  # noqa: BLE001 - one bad page must not stop the run
                    print(f"SKIP page {page_id}: download failed for {file_id}: {exc}")
                    skipped += 1
                    continue
                decoded = blob.decode("utf-8", errors="replace")
                if "\x00" in decoded:
                    # The stored blob is binary (an image or PDF saved as
                    # a page), not Markdown. Storing its bytes as search
                    # text would only pollute the index.
                    print(
                        f"SKIP page {page_id}: blob {file_id} looks binary, "
                        "not text."
                    )
                    skipped += 1
                    continue
                try:
                    text = markdown_to_search_text(decoded) or None
                    if text is None:
                        print(f"SKIP page {page_id}: blob {file_id} has no text.")
                        skipped += 1
                        continue
                    await session.execute(
                        update(Page)
                        .where(Page.id == page_id)
                        .values(search_text=text)
                    )
                    await session.commit()
                except Exception as exc:  # noqa: BLE001 - one bad page must not stop the run
                    await session.rollback()
                    print(f"SKIP page {page_id}: update failed: {exc}")
                    skipped += 1
                    continue
                updated += 1
    finally:
        await close_engine()

    print(f"updated: {updated}, skipped: {skipped}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
