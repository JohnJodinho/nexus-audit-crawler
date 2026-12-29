"""Versioned database migrations for the API and crawler schema."""

from __future__ import annotations

import datetime
import logging
from collections.abc import Callable

from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    MetaData,
    String,
    Table,
    insert,
    select,
    text,
)
from sqlalchemy.engine import Connection

from app.db.engine import get_engine

log = logging.getLogger("audit_crawler.db.migrations")

_metadata = MetaData()
_schema_migrations = Table(
    "schema_migrations",
    _metadata,
    # A single integer version keeps deployment checks cheap and deterministic.
    # Migration names remain visible for operators in the same table.
    Column("version", Integer, primary_key=True),
    Column("name", String(128), nullable=False),
    Column(
        "applied_at", DateTime(timezone=True), nullable=False
    ),
)


def _apply_baseline(connection: Connection) -> None:
    """Create all SQLAlchemy-managed tables for a new or legacy database."""
    from app.models.schema import Base

    if connection.dialect.name == "postgresql":
        # The page_chunks embedding column is a pgvector VECTOR. The
        # extension must exist before create_all renders that type.
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
    Base.metadata.create_all(connection)


def _add_page_html_file_id(connection: Connection) -> None:
    """Add ``pages.html_file_id`` so HTML blobs have a DB pointer.

    HTML uploads were previously recorded only inside the ``metadata`` JSONB
    blob, so a crawl delete could not join HTML blobs to pages and purge
    them (Phase 1 findings P0-3/L5). The column is added only when missing,
    and existing rows are backfilled from ``metadata ->> 'html_file_id'``.
    """
    from sqlalchemy import inspect

    columns = {col["name"] for col in inspect(connection).get_columns("pages")}
    if "html_file_id" not in columns:
        connection.execute(text("ALTER TABLE pages ADD COLUMN html_file_id TEXT"))
    connection.execute(
        text(
            "UPDATE pages SET html_file_id = metadata ->> 'html_file_id' "
            "WHERE html_file_id IS NULL AND metadata ->> 'html_file_id' IS NOT NULL"
        )
    )


def _add_system_logs(connection: Connection) -> None:
    """Create ``public.system_logs`` (Phase 3 Part B observability).

    Explicit versioned step (migration 3) so existing deployments apply
    it at boot via ``init_db()`` — do NOT rely on
    ``Base.metadata.create_all`` for it. Idempotent: every statement
    uses ``IF NOT EXISTS``.
    """
    connection.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.system_logs (
                id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                level       VARCHAR(16) NOT NULL,
                component   VARCHAR(64) NOT NULL,
                event_type  VARCHAR(64) NOT NULL,
                crawl_id    UUID NULL,
                request_id  VARCHAR(64) NULL,
                message     TEXT NOT NULL,
                details     JSONB NOT NULL DEFAULT '{}'::jsonb
            )
            """
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_system_logs_created_at "
            "ON public.system_logs (created_at DESC)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_system_logs_component_event "
            "ON public.system_logs (component, event_type, created_at DESC)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_system_logs_crawl "
            "ON public.system_logs (crawl_id, created_at DESC) "
            "WHERE crawl_id IS NOT NULL"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_system_logs_level "
            "ON public.system_logs (level, created_at DESC) "
            "WHERE level IN ('ERROR', 'CRITICAL')"
        )
    )


def _reconcile_n5_depth_dropped_inventory(connection: Connection) -> None:
    """Reconcile stale queued inventory rows left by the N5 depth drop.

    Live bug, 20 Dec 2026: the spider enqueued over-depth links and wrote
    queued inventory rows, but the worker's Gate 2 dropped them silently
    (no telemetry, no inventory update), so they stayed ``queued`` forever
    on finished crawls. The run log for GitHub Actions run #25 proves 45
    ``[DEPTH] depth=3 > MAX_DEPTH=2`` drops for crawl
    ``ce7f34b3-63ea-5f64-85af-a59baf727457`` (www.zibeh.ng), all
    ``/apply?course=<slug>`` URLs linked from depth-2 course pages.

    The predicate pins the migration to exactly those proven rows, and to
    no others:

    - the crawl is ``finished`` (it will never process anything again);
    - the row is still ``queued``;
    - the URL is ``/apply`` (the proven depth-3 family);
    - the crawl's configured ``max_depth`` is 2, so a depth-3 discovery
      is necessarily a depth-limit drop;
    - no ``pages`` row exists for the URL, proving it was never processed.

    Verified against live data before this migration was written: the
    predicate matches exactly 45 rows, all on ``ce7f34b3-…``.

    Deliberately NOT touched: the 213 queued rows on the four November
    zibeh.ng crawls that DO have a matching ``pages`` row. Those URLs
    were processed; their rows were simply never flipped from queued to
    processed by the older code, which is a different defect (stale
    marking, not dropped work) and needs its own backfill. Also not
    touched: the 18 queued rows with no page row on the November crawls
    (max_depth 3 to 4, so depth is not the cause there; the 15 on
    ``becd192e-…`` look like page-budget drops at 100/100 pages, the other
    3 are unexplained). Their causes are unestablished, so labelling
    them depth drops would invent a cause.

    Idempotent: the ``processing_status = 'queued'`` filter means a
    re-run matches nothing.
    """
    result = connection.execute(
        text(
            """
            UPDATE public.url_inventory AS i
            SET processing_status = 'excluded',
                discovery_status = 'excluded',
                exclusion_reason = 'MAX_DEPTH_REACHED',
                processed_at = now()
            WHERE i.processing_status = 'queued'
              AND i.normalized_path = '/apply'
              AND EXISTS (
                  SELECT 1 FROM public.crawls AS c
                  WHERE c.id = i.crawl_id
                    AND c.status = 'finished'
                    -- Guard the cast: a malformed historical config must
                    -- never fail the boot migration, so only numeric
                    -- max_depth values are compared.
                    AND (c.config ->> 'max_depth') ~ '^[0-9]+$'
                    AND (c.config ->> 'max_depth')::int = 2
              )
              AND NOT EXISTS (
                  SELECT 1 FROM public.pages AS p
                  WHERE p.crawl_id = i.crawl_id
                    AND p.url = i.normalized_url
              )
            """
        )
    )
    log.info(
        "[DB] Migration 4 reconciled %s stale queued inventory row(s) "
        "as depth-limit exclusions (N5).",
        result.rowcount,
    )


def _add_page_search_text_and_vector(connection: Connection) -> None:
    """Add ``pages.search_text`` and a generated ``search_vector`` (Phase 1).

    Content search for the query layer: ``search_text`` holds the stripped
    plain text of the page Markdown, written at persist time, and
    ``search_vector`` is a stored generated ``tsvector`` over it with
    English stemming only in Phase 1. The vector is generated, so the
    backfill and the worker only ever write ``search_text``.

    The GIN index covers the vector alone. A composite GIN index on
    (crawl_id, search_vector) would need the btree_gin extension for the
    uuid column, which is not installed, so Phase 1 keeps the vector
    index alone and the crawl filter stays a btree lookup.

    Idempotent: the columns are added only when missing and the index
    uses ``IF NOT EXISTS``. The generated column expression must match
    the ``Computed`` expression on the Page model exactly, since a fresh
    database gets the column from ``create_all`` while an existing one
    gets it here.
    """
    from sqlalchemy import inspect

    columns = {col["name"] for col in inspect(connection).get_columns("pages")}
    if "search_text" not in columns:
        connection.execute(text("ALTER TABLE pages ADD COLUMN search_text TEXT"))
    if "search_vector" not in columns:
        connection.execute(
            text(
                "ALTER TABLE pages ADD COLUMN search_vector TSVECTOR "
                "GENERATED ALWAYS AS "
                "(to_tsvector('english', coalesce(search_text, ''))) STORED"
            )
        )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_pages_search_vector "
            "ON public.pages USING GIN (search_vector)"
        )
    )


def _add_page_chunks(connection: Connection) -> None:
    """Create ``public.page_chunks`` (query layer Phase 2, migration 6).

    One row per frozen-config chunk of a crawled page: breadcrumb-prefixed
    text capped at 512 tokens and 2048 characters, heading path, token
    and char counts, source offsets for citations, a 768-dim BGE
    embedding (NULL until embedded), and a generated tsvector over the
    chunk text for the BM25 leg of hybrid retrieval.

    Self-contained: it references only the chunks table itself and the
    pages/crawls foreign keys. It does NOT reference ``pages.search_text``
    or ``pages.search_vector`` (Phase 1 migration 5), which runs
    immediately before it in the migration list. The generated column
    expression must match the ``Computed`` expression on the PageChunk
    model exactly.

    Idempotent: the extension, table and indexes all use
    ``IF NOT EXISTS``. The ivfflat vector index is built on an empty
    table at migration time and fills as embeddings land.
    """
    connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
    connection.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.page_chunks (
                id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                crawl_id        UUID NOT NULL REFERENCES public.crawls (id) ON DELETE CASCADE,
                page_id         BIGINT NOT NULL REFERENCES public.pages (id) ON DELETE CASCADE,
                chunk_index     INTEGER NOT NULL,
                chunker_version VARCHAR(32) NOT NULL DEFAULT 'phase2-v1',
                text            TEXT NOT NULL,
                heading_path    TEXT[] NOT NULL DEFAULT '{}',
                breadcrumb      TEXT NULL,
                token_count     INTEGER NOT NULL DEFAULT 0,
                char_count      INTEGER NOT NULL DEFAULT 0,
                start_offset    INTEGER NULL,
                end_offset      INTEGER NULL,
                embedding       VECTOR(768) NULL,
                search_vector   TSVECTOR GENERATED ALWAYS AS
                    (to_tsvector('english', coalesce(text, ''))) STORED,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
                CONSTRAINT uq_page_chunk_version
                    UNIQUE (page_id, chunk_index, chunker_version)
            )
            """
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_page_chunks_crawl_page "
            "ON public.page_chunks (crawl_id, page_id)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_page_chunks_search_vector "
            "ON public.page_chunks USING GIN (search_vector)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_page_chunks_embedding "
            "ON public.page_chunks USING ivfflat (embedding vector_cosine_ops) "
            "WITH (lists = 100)"
        )
    )


def _add_graph_entities_and_edges(connection: Connection) -> None:
    """Create the entity graph tables (query layer Stage 4, migration 7).

    One distinct entity per crawl (``graph_entities``), one mention
    per entity per chunk (``graph_entity_mentions``), and one relation
    per entity pair (``graph_edges``). Entities are PERSON and ORG
    names found by deterministic extraction only: small-model NER and
    team-page structure parsing. No keyword list anywhere.

    ``graph_entities`` dedups by (crawl_id, name, label), so the same
    person named on many pages is one node; ``mention_count`` is the
    number of chunks that mention it. ``graph_entity_mentions`` ties
    each entity to the chunks that evidence it, so answers can cite
    them. ``graph_edges`` holds two relations: ``co_occurs`` (two
    entities in the same chunk, one edge per unordered pair per crawl,
    weight is the shared chunk count, role is empty) and ``has_role``
    (a PERSON with a role in an ORG, from team-page structure, one
    edge per person, org and role). Co-occurrence edges are stored
    with the lower entity id first so the pair is unordered.

    Idempotent: the tables and indexes all use ``IF NOT EXISTS``.
    """
    connection.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.graph_entities (
                id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                crawl_id        UUID NOT NULL REFERENCES public.crawls (id) ON DELETE CASCADE,
                name            TEXT NOT NULL,
                label           VARCHAR(16) NOT NULL,
                source          VARCHAR(16) NOT NULL,
                mention_count   INTEGER NOT NULL DEFAULT 0,
                created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
                CONSTRAINT uq_graph_entity_crawl_name_label
                    UNIQUE (crawl_id, name, label)
            )
            """
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_entities_crawl "
            "ON public.graph_entities (crawl_id)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_entities_crawl_name "
            "ON public.graph_entities (crawl_id, name)"
        )
    )
    connection.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.graph_entity_mentions (
                id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                entity_id   BIGINT NOT NULL REFERENCES public.graph_entities (id) ON DELETE CASCADE,
                crawl_id    UUID NOT NULL REFERENCES public.crawls (id) ON DELETE CASCADE,
                page_id     BIGINT NOT NULL REFERENCES public.pages (id) ON DELETE CASCADE,
                chunk_id    BIGINT NOT NULL REFERENCES public.page_chunks (id) ON DELETE CASCADE,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                CONSTRAINT uq_graph_mention_entity_chunk
                    UNIQUE (entity_id, chunk_id)
            )
            """
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_mentions_crawl "
            "ON public.graph_entity_mentions (crawl_id)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_mentions_entity "
            "ON public.graph_entity_mentions (entity_id)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_mentions_chunk "
            "ON public.graph_entity_mentions (chunk_id)"
        )
    )
    connection.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS public.graph_edges (
                id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                crawl_id            UUID NOT NULL REFERENCES public.crawls (id) ON DELETE CASCADE,
                source_entity_id    BIGINT NOT NULL REFERENCES public.graph_entities (id) ON DELETE CASCADE,
                target_entity_id    BIGINT NOT NULL REFERENCES public.graph_entities (id) ON DELETE CASCADE,
                relation            VARCHAR(16) NOT NULL,
                role                TEXT NOT NULL DEFAULT '',
                weight              INTEGER NOT NULL DEFAULT 1,
                chunk_id            BIGINT NULL REFERENCES public.page_chunks (id) ON DELETE CASCADE,
                page_id             BIGINT NULL REFERENCES public.pages (id) ON DELETE CASCADE,
                created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
                CONSTRAINT uq_graph_edge_pair
                    UNIQUE (crawl_id, source_entity_id, target_entity_id, relation, role)
            )
            """
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_edges_crawl "
            "ON public.graph_edges (crawl_id)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_edges_source "
            "ON public.graph_edges (source_entity_id)"
        )
    )
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_graph_edges_target "
            "ON public.graph_edges (target_entity_id)"
        )
    )


_MIGRATIONS: tuple[tuple[int, str, Callable[[Connection], None]], ...] = (
    (1, "baseline_schema", _apply_baseline),
    (2, "add_page_html_file_id", _add_page_html_file_id),
    (3, "add_system_logs", _add_system_logs),
    (4, "reconcile_n5_depth_dropped_inventory", _reconcile_n5_depth_dropped_inventory),
    (5, "add_page_search_text_and_vector", _add_page_search_text_and_vector),
    (6, "add_page_chunks", _add_page_chunks),
    (7, "add_graph_entities_and_edges", _add_graph_entities_and_edges),
)


def _lock_migrations(connection: Connection) -> None:
    """Serialize migration runners when multiple API instances start together."""
    if connection.dialect.name == "postgresql":
        connection.execute(text("SELECT pg_advisory_xact_lock(:lock_key)"), {"lock_key": 481923})


async def run_migrations(engine=None) -> None:
    """Apply pending migrations atomically before the API accepts requests."""
    target_engine = engine or get_engine()
    async with target_engine.begin() as connection:
        await connection.run_sync(_lock_migrations)
        await connection.run_sync(_metadata.create_all)
        applied = dict(
            (
                await connection.execute(
                    select(_schema_migrations.c.version, _schema_migrations.c.name)
                )
            ).all()
        )

        for version, name, migration in _MIGRATIONS:
            applied_name = applied.get(version)
            if applied_name is not None and applied_name != name:
                raise RuntimeError(
                    f"Migration version {version} is recorded as {applied_name!r}, "
                    f"not {name!r}."
                )
            if applied_name is not None:
                continue
            await connection.run_sync(migration)
            await connection.execute(
                insert(_schema_migrations).values(
                    version=version,
                    name=name,
                    applied_at=datetime.datetime.now(datetime.timezone.utc),
                )
            )
            log.info("[DB] Applied migration %s (%s).", version, name)
