"""Verify that every markdown blob referenced by pages exists in Appwrite.

Previously this script only printed Redis stream lengths for a hardcoded
crawl alias despite its name (Phase 1 finding P3-6). It now does what the
filename says: it reads the distinct ``markdown_file_id`` values from the
``pages`` table (optionally scoped to one crawl) and checks each one
exists in the Appwrite bucket, reporting missing blobs.

Usage:
    python scripts/check_appwrite_markdowns.py [--crawl-id <crawl_id>]
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from sqlalchemy import distinct, select

from app.db.engine import close_engine, get_sessionmaker
from app.models.schema import Page
from app.storage.appwrite_client import storage_client


async def main() -> int:
    parser = argparse.ArgumentParser(
        description="Check Appwrite markdown blobs referenced by pages."
    )
    parser.add_argument(
        "--crawl-id",
        default=None,
        help="Only check pages of this crawl (UUID or crawl alias).",
    )
    args = parser.parse_args()

    if not storage_client.is_configured:
        print("Appwrite storage is not configured; cannot verify blobs.")
        return 2

    session_factory = get_sessionmaker()
    try:
        async with session_factory() as session:
            stmt = select(distinct(Page.markdown_file_id)).where(
                Page.markdown_file_id.is_not(None)
            )
            if args.crawl_id:
                from app.api.deps import resolve_crawl_uuid

                stmt = stmt.where(
                    Page.crawl_id == resolve_crawl_uuid(args.crawl_id)
                )
            rows = (await session.execute(stmt)).scalars().all()
    finally:
        await close_engine()

    file_ids = sorted({file_id for file_id in rows if file_id})
    print(f"markdown_file_id values referenced by pages: {len(file_ids)}")
    missing: list[str] = []
    for file_id in file_ids:
        try:
            exists = await storage_client.file_exists(file_id)
        except Exception as exc:  # noqa: BLE001 - report and continue
            print(f"ERROR checking {file_id}: {exc}")
            missing.append(file_id)
            continue
        if not exists:
            missing.append(file_id)
            print(f"MISSING: {file_id}")

    print(f"missing markdown blobs: {len(missing)}")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
