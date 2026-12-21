"""
tests/test_write_scope_canary.py
=================================
Tests for the Appwrite write-scope canary (boot gate only).

The read-only ``ping()`` cannot tell a read-only API key from a
read/write one, so the boot gate calls ``verify_write_scope()`` after
``ping()`` to prove the key can write to the Nexus bucket. These tests
cover the client probe (pass, write failure, empty return, cleanup
failure, unconfigured) and the gate wiring (canary runs at boot only,
fails startup on failure, never runs from ``/health``/``/ready``).
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.storage.appwrite_client import AppwriteStorageClient


def _configured_client() -> AppwriteStorageClient:
    return AppwriteStorageClient(
        endpoint="https://test.appwrite.io/v1",
        project_id="test_proj",
        api_key="test_key",
        bucket_id="test_bucket",
    )


class TestVerifyWriteScope:
    async def test_pass_uploads_then_deletes_unique_canary_file(self):
        client = _configured_client()
        with (
            patch.object(client, "upload_bytes", new=AsyncMock(return_value="canary_file_id")) as mock_upload,
            patch.object(client, "delete_file", new=AsyncMock()) as mock_delete,
        ):
            await client.verify_write_scope()

        mock_upload.assert_awaited_once()
        file_id, filename, data, mime_type = mock_upload.await_args.args
        assert file_id.startswith("canary_")
        assert len(file_id) <= 36  # Appwrite file-id limit
        assert filename == f"{file_id}.txt"
        assert data == b"nexus-write-scope-canary\n"
        assert mime_type == "text/plain"
        mock_delete.assert_awaited_once_with(file_id)

    async def test_file_id_is_unique_per_boot(self):
        client = _configured_client()
        seen = set()
        with patch.object(client, "delete_file", new=AsyncMock()):
            for _ in range(5):
                with patch.object(
                    client, "upload_bytes", new=AsyncMock(return_value="x")
                ) as mock_upload:
                    await client.verify_write_scope()
                    seen.add(mock_upload.await_args.args[0])
        assert len(seen) == 5

    async def test_write_failure_raises_and_skips_delete(self):
        client = _configured_client()
        with (
            patch.object(
                client, "upload_bytes", new=AsyncMock(side_effect=RuntimeError("boom"))
            ),
            patch.object(client, "delete_file", new=AsyncMock()) as mock_delete,
        ):
            with pytest.raises(RuntimeError, match="write-scope canary upload failed"):
                await client.verify_write_scope()
        mock_delete.assert_not_awaited()

    async def test_empty_upload_return_raises_and_skips_delete(self):
        # upload_* return "" when unconfigured; the canary must treat
        # that as failure, never as a pass.
        client = _configured_client()
        with (
            patch.object(client, "upload_bytes", new=AsyncMock(return_value="")),
            patch.object(client, "delete_file", new=AsyncMock()) as mock_delete,
        ):
            with pytest.raises(RuntimeError, match="returned no file id"):
                await client.verify_write_scope()
        mock_delete.assert_not_awaited()

    async def test_cleanup_failure_fails_startup(self):
        # Delete scope is part of write scope: a write that cannot be
        # cleaned up fails the canary rather than leaving an orphan.
        client = _configured_client()
        with (
            patch.object(client, "upload_bytes", new=AsyncMock(return_value="canary_file_id")),
            patch.object(
                client, "delete_file", new=AsyncMock(side_effect=RuntimeError("no delete scope"))
            ),
        ):
            with pytest.raises(RuntimeError, match="cleanup failed"):
                await client.verify_write_scope()

    async def test_unconfigured_client_raises_without_uploading(self):
        client = AppwriteStorageClient(endpoint="", project_id="", api_key="", bucket_id="")
        with patch.object(client, "upload_bytes", new=AsyncMock()) as mock_upload:
            with pytest.raises(RuntimeError, match="not configured"):
                await client.verify_write_scope()
        mock_upload.assert_not_awaited()


class _FakeRedis:
    async def ping(self):
        return True

    async def aclose(self):
        return None


class _FakeSession:
    async def execute(self, *args, **kwargs):
        return MagicMock()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeSessionFactory:
    def __call__(self):
        return _FakeSession()


class _FakeAppwrite:
    is_configured = True

    def __init__(self, canary=None):
        self.canary = canary if canary is not None else AsyncMock(return_value=None)
        self.verify_write_scope = self.canary

    async def ping(self):
        return None


class TestBootGateCanary:
    async def test_gate_passes_and_runs_canary_when_all_dependencies_ok(self):
        from app.api.health_checks import ensure_core_dependencies

        fake = _FakeAppwrite()
        await ensure_core_dependencies(
            redis_factory=_FakeRedis,
            session_factory=_FakeSessionFactory(),
            appwrite=fake,
        )
        fake.canary.assert_awaited_once()

    async def test_gate_fails_startup_when_canary_fails(self):
        from app.api.health_checks import ensure_core_dependencies

        fake = _FakeAppwrite(
            canary=AsyncMock(side_effect=RuntimeError("write scope denied"))
        )
        with pytest.raises(RuntimeError, match="write scope unavailable"):
            await ensure_core_dependencies(
                redis_factory=_FakeRedis,
                session_factory=_FakeSessionFactory(),
                appwrite=fake,
            )

    async def test_gate_skips_canary_when_another_dependency_is_down(self):
        from app.api.health_checks import ensure_core_dependencies

        def failing_redis_factory():
            raise ConnectionError("redis down")

        fake = _FakeAppwrite()
        with pytest.raises(RuntimeError, match="Core dependencies unavailable"):
            await ensure_core_dependencies(
                redis_factory=failing_redis_factory,
                session_factory=_FakeSessionFactory(),
                appwrite=fake,
            )
        fake.canary.assert_not_awaited()

    async def test_health_probe_never_runs_canary(self):
        # /health and /ready use check_dependencies; the canary must run
        # only in the boot gate, never on a health probe.
        from app.api.health_checks import check_dependencies

        fake = _FakeAppwrite()
        results = await check_dependencies(
            redis_factory=_FakeRedis,
            session_factory=_FakeSessionFactory(),
            appwrite=fake,
        )
        assert results["appwrite"]["status"] == "ok"
        fake.canary.assert_not_awaited()
