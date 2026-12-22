"""Per-dependency health checks for the Nexus Audit Query API.

``/health`` reports each core dependency (Redis, Postgres, Appwrite) and
``/ready`` only returns 200 when all of them are up. The API lifespan calls
:func:`ensure_core_dependencies` at boot and refuses to start when any core
dependency is unreachable (Phase 1 findings L1/L10, John's Phase 2
requirement). The boot gate additionally runs an Appwrite write-scope
canary (upload then delete a tiny probe file) after the read-only ping:
``/health`` and ``/ready`` never write. No secret value is ever included
in a result or a log line: the Redis entry reports scheme/host/port only.
"""

from __future__ import annotations

import asyncio
import datetime
import logging
from typing import Any

from sqlalchemy import text

from app.db.engine import get_sessionmaker
from app.redis_client import create_redis_pool, redacted_redis_url
from app.storage.appwrite_client import storage_client

log = logging.getLogger("audit_crawler.api.health")

_CHECK_TIMEOUT_SECONDS = 5.0


async def check_dependencies(
    redis_factory=None,
    session_factory=None,
    appwrite=None,
) -> dict[str, dict[str, str]]:
    """Probe each core dependency once; never raise.

    Returns ``{"redis": {"status": "ok"|"error", "detail": ...}, ...}``.
    Factories are injectable so tests can simulate a down dependency
    without touching live services.
    """
    results: dict[str, dict[str, str]] = {}

    # Redis ---------------------------------------------------------------
    try:
        redis = (redis_factory or create_redis_pool)()
        try:
            await asyncio.wait_for(redis.ping(), timeout=_CHECK_TIMEOUT_SECONDS)
        finally:
            try:
                await redis.aclose()
            except Exception:
                pass
        results["redis"] = {
            "status": "ok",
            "detail": redacted_redis_url(),
        }
    except Exception as exc:  # noqa: BLE001 - health must report, not raise
        results["redis"] = {"status": "error", "detail": type(exc).__name__}

    # Postgres ------------------------------------------------------------
    try:
        factory = session_factory or get_sessionmaker()
        async with factory() as session:
            await asyncio.wait_for(
                session.execute(text("SELECT 1")), timeout=_CHECK_TIMEOUT_SECONDS
            )
        results["postgres"] = {"status": "ok", "detail": "SELECT 1 succeeded"}
    except Exception as exc:  # noqa: BLE001
        results["postgres"] = {"status": "error", "detail": type(exc).__name__}

    # Appwrite ------------------------------------------------------------
    client = appwrite if appwrite is not None else storage_client
    try:
        if not client.is_configured:
            raise RuntimeError("Appwrite storage is not configured.")
        await asyncio.wait_for(client.ping(), timeout=_CHECK_TIMEOUT_SECONDS)
        results["appwrite"] = {"status": "ok", "detail": "bucket reachable"}
    except Exception as exc:  # noqa: BLE001
        results["appwrite"] = {"status": "error", "detail": str(exc)}

    return results


def dependencies_healthy(results: dict[str, dict[str, str]]) -> bool:
    """True only when every reported dependency is ``ok``."""
    return bool(results) and all(
        entry.get("status") == "ok" for entry in results.values()
    )


async def ensure_core_dependencies(
    redis_factory=None,
    session_factory=None,
    appwrite=None,
) -> dict[str, dict[str, str]]:
    """Probe every core dependency and raise unless all are healthy.

    Called from the API lifespan: the process must not start serving
    traffic with a dead Redis, database or blob store. Each dependency is
    logged (redacted) so a failed boot says which one failed.
    """
    results = await check_dependencies(
        redis_factory=redis_factory,
        session_factory=session_factory,
        appwrite=appwrite,
    )
    for name, entry in results.items():
        if entry["status"] == "ok":
            log.info("[HEALTH] Dependency '%s' OK (%s).", name, entry["detail"])
        else:
            log.error("[HEALTH] Dependency '%s' FAILED: %s.", name, entry["detail"])
    # Phase 3 Part B (W-1): persist the boot-time probe result. A boot
    # failure kills the process before it can write, so the durable
    # signal of a boot-loop is the *absence* of new heartbeats after the
    # last healthy probe (see observability.maybe_record_health).
    from app.observability import schedule_health_recording

    schedule_health_recording(results)
    # Write-scope canary (boot gate only, never /health or /ready): the
    # read-only ping above cannot tell a read-only API key from a
    # read/write one, so prove the key can write to the Nexus bucket
    # before serving. Runs only when every dependency already passed;
    # a canary failure raises the same way any other dependency failure
    # does. A transient Appwrite outage at boot fails startup here, the
    # same as for the other dependencies (intended gate behaviour).
    if dependencies_healthy(results):
        client = appwrite if appwrite is not None else storage_client
        try:
            await asyncio.wait_for(
                client.verify_write_scope(), timeout=_CHECK_TIMEOUT_SECONDS
            )
        except Exception as exc:  # noqa: BLE001 - boot gate must fail closed
            log.error(
                "[HEALTH] Appwrite write-scope canary FAILED: %s.",
                type(exc).__name__,
            )
            raise RuntimeError(
                "Appwrite write scope unavailable at startup: "
                f"{type(exc).__name__}."
            ) from exc
        log.info("[HEALTH] Appwrite write-scope canary passed.")
    if not dependencies_healthy(results):
        failed = sorted(
            name for name, entry in results.items() if entry["status"] != "ok"
        )
        raise RuntimeError(
            f"Core dependencies unavailable at startup: {', '.join(failed)}."
        )
    return results


# Small TTL cache so Render's ~5 s health probes do not hammer Appwrite.
_CACHE_TTL = datetime.timedelta(seconds=5)
_cached_results: dict[str, dict[str, str]] | None = None
_cached_at: datetime.datetime | None = None


async def cached_dependency_status() -> dict[str, dict[str, str]]:
    """Dependency status, re-probed at most once per cache TTL."""
    global _cached_results, _cached_at
    now = datetime.datetime.now(datetime.UTC)
    if _cached_results is not None and _cached_at is not None:
        if now - _cached_at < _CACHE_TTL:
            return _cached_results
    _cached_results = await check_dependencies()
    _cached_at = now
    # Phase 3 Part B (W-1): record on state change / failure + a 60 s
    # heartbeat — never on every probe (Render probes ~every 5 s).
    from app.observability import schedule_health_recording

    schedule_health_recording(_cached_results)
    return _cached_results


def reset_dependency_cache() -> None:
    """Test helper: drop the cached health-check results."""
    global _cached_results, _cached_at
    _cached_results = None
    _cached_at = None
    from app.observability import reset_health_recording

    reset_health_recording()
