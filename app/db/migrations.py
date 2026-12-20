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


_MIGRATIONS: tuple[tuple[int, str, Callable[[Connection], None]], ...] = (
    (1, "baseline_schema", _apply_baseline),
    (2, "add_page_html_file_id", _add_page_html_file_id),
    (3, "add_system_logs", _add_system_logs),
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
