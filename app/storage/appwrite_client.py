"""
app/storage/appwrite_client.py
==============================
Appwrite Blob Storage client for the Enterprise AI Audit Crawler.

Stores large unstructured artifacts (Markdown documents, screenshots,
raw HTML dumps) in Appwrite Storage buckets, keeping the Postgres database
lean, fast, and free of heavy text/binary bloat.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any, Optional

from app.config import settings

log = logging.getLogger("audit_crawler.storage")

# Nexus-only prefix for boot-time write-scope canary files. It can never
# collide with real crawl artifacts (md_, html_, shot_, hyd_, xhr_), so a
# canary file is always recognisable — and removable — as a probe, not
# crawl data. Appwrite is shared across projects; the canary writes only
# to the configured Nexus bucket (self.bucket_id, from settings).
_CANARY_FILE_PREFIX = "canary_"


class AppwriteStorageClient:
    """
    Asynchronous-friendly client wrapper for Appwrite Storage.
    """

    def __init__(
        self,
        endpoint: Optional[str] = None,
        project_id: Optional[str] = None,
        api_key: Optional[str] = None,
        bucket_id: Optional[str] = None,
    ) -> None:
        self.endpoint = endpoint if endpoint is not None else settings.APP_WRITE_API_ENDPOINT
        self.project_id = project_id if project_id is not None else settings.APP_WRITE_PROJECT_ID
        self.api_key = api_key if api_key is not None else settings.APP_WRITE_API_KEY
        self.bucket_id = bucket_id if bucket_id is not None else settings.APP_WRITE_BUCKET_ID

        self._client = None
        self._storage = None

    def _get_storage(self):
        """Lazy-initialize the Appwrite Storage service."""
        if self._storage is None:
            from appwrite.client import Client
            from appwrite.services.storage import Storage

            client = Client()
            if self.endpoint:
                client.set_endpoint(self.endpoint)
            if self.project_id:
                client.set_project(self.project_id)
            if self.api_key:
                client.set_key(self.api_key)

            self._client = client
            self._storage = Storage(client)
        return self._storage

    @property
    def is_configured(self) -> bool:
        """True when all values needed for a storage call are present."""
        return bool(self.bucket_id and self.api_key and self.project_id)

    def _require_configured(self, operation: str) -> bool:
        """Log (loudly) when an upload is skipped for missing configuration.

        Uploads used to return ``""`` silently here, so a crawl could report
        success while no content was stored (Phase 1 finding P0-1). Callers
        must now treat a missing configuration as a failure; this log line
        makes the skip visible even when a caller forgets.
        """
        if self.is_configured:
            return True
        log.error(
            "[STORAGE] Appwrite storage is not configured; cannot %s. "
            "Set APP_WRITE_PROJECT_ID, APP_WRITE_API_KEY and APP_WRITE_BUCKET_ID.",
            operation,
        )
        return False

    async def _upload_via_executor(
        self, operation: str, file_id: str, filename: str, data_bytes: bytes, mime_type: str
    ) -> str:
        """Run ``_sync_upload`` off the event loop; record failures (W-4).

        The failure row carries the operation, the first 8 chars of the
        file id and the exception class only — never the key, never the
        file content. The exception still propagates so callers keep the
        fail-closed behaviour (P0-1: a failed upload must never be
        persisted as a success).
        """
        loop = asyncio.get_event_loop()
        try:
            return await loop.run_in_executor(
                None, self._sync_upload, file_id, filename, data_bytes, mime_type
            )
        except Exception as exc:
            from app.observability import emit_event

            emit_event(
                "ERROR", "appwrite", "appwrite_upload_failed",
                f"Appwrite {operation} failed.",
                details={
                    "operation": operation,
                    "file_id_prefix": file_id[:8],
                    "error_class": type(exc).__name__,
                },
            )
            raise

    async def ping(self) -> None:
        """Cheap liveness check: the bucket must exist and be readable.

        Raises when storage is unconfigured or the bucket cannot be read.
        Used by the API startup dependency gate (``/ready``).
        """
        if not self.is_configured:
            raise RuntimeError("Appwrite storage is not configured.")
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(None, self._sync_ping)
        except Exception as exc:
            from app.observability import emit_event

            emit_event(
                "ERROR", "appwrite", "appwrite_ping_failed",
                "Appwrite bucket ping failed.",
                details={"operation": "ping", "error_class": type(exc).__name__},
            )
            raise

    def _sync_ping(self) -> None:
        storage = self._get_storage()
        storage.get_bucket(bucket_id=self.bucket_id)

    async def verify_write_scope(self) -> None:
        """Boot-time write-scope probe: upload then delete a tiny canary file.

        The read-only ``ping()`` cannot tell a read-only API key from a
        read/write one, so the boot gate calls this after ``ping()`` to
        prove the key can actually write to the Nexus bucket. Raises
        when storage is unconfigured, when the upload returns ``""``
        (the unconfigured-client skip) or raises, or when the cleanup
        delete fails. Delete scope is part of write scope, so a failed
        cleanup fails startup rather than leaving an orphan file behind.

        The file id is unique per boot (``canary_`` + 24 hex chars, 31
        chars, inside Appwrite's 36-char limit) and carries the
        Nexus-only prefix, so it cannot collide with real crawl files
        or with a canary from another boot. The delete runs in a
        ``finally`` block whenever an upload actually happened. Only the
        configured Nexus bucket is ever written to. Runs only from the
        boot gate, never from ``/health`` or ``/ready``.
        """
        if not self.is_configured:
            raise RuntimeError("Appwrite storage is not configured.")
        file_id = f"{_CANARY_FILE_PREFIX}{uuid.uuid4().hex[:24]}"
        filename = f"{file_id}.txt"
        uploaded = False
        try:
            try:
                returned_id = await self.upload_bytes(
                    file_id, filename, b"nexus-write-scope-canary\n", "text/plain"
                )
            except Exception as exc:  # noqa: BLE001 - canary must fail closed
                log.error(
                    "[STORAGE] Appwrite write-scope canary upload failed: %s.",
                    type(exc).__name__,
                )
                raise RuntimeError(
                    "Appwrite write-scope canary upload failed: "
                    f"{type(exc).__name__}."
                ) from exc
            if not returned_id:
                raise RuntimeError(
                    "Appwrite write-scope canary upload returned no file id "
                    "(storage unconfigured or upload skipped)."
                )
            uploaded = True
        finally:
            if uploaded:
                try:
                    await self.delete_file(file_id)
                except Exception as exc:  # noqa: BLE001 - delete scope is write scope
                    log.error(
                        "[STORAGE] Appwrite write-scope canary cleanup failed: %s.",
                        type(exc).__name__,
                    )
                    raise RuntimeError(
                        "Appwrite write-scope canary cleanup failed: "
                        f"{type(exc).__name__}; delete scope is part of "
                        "write scope."
                    ) from exc
        log.info(
            "[STORAGE] Appwrite write-scope canary passed for file %s.",
            file_id,
        )

    async def delete_file(self, file_id: str) -> None:
        """Delete one blob. Raises on failure so callers can record it."""
        if not self.is_configured:
            raise RuntimeError("Appwrite storage is not configured.")
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(None, self._sync_delete, file_id)
        except Exception as exc:
            from app.observability import emit_event

            emit_event(
                "ERROR", "appwrite", "appwrite_delete_failed",
                "Appwrite blob delete failed.",
                details={
                    "operation": "delete",
                    "file_id_prefix": file_id[:8],
                    "error_class": type(exc).__name__,
                },
            )
            raise

    def _sync_delete(self, file_id: str) -> None:
        storage = self._get_storage()
        storage.delete_file(bucket_id=self.bucket_id, file_id=file_id)

    async def file_exists(self, file_id: str) -> bool:
        """True when the blob exists; False when Appwrite reports it missing."""
        if not self.is_configured:
            raise RuntimeError("Appwrite storage is not configured.")
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._sync_file_exists, file_id)

    def _sync_file_exists(self, file_id: str) -> bool:
        from appwrite.exception import AppwriteException

        storage = self._get_storage()
        try:
            storage.get_file(bucket_id=self.bucket_id, file_id=file_id)
            return True
        except AppwriteException as exc:
            if exc.code == 404:
                return False
            raise
        """Lazy-initialize the Appwrite Storage service."""
        if self._storage is None:
            from appwrite.client import Client
            from appwrite.services.storage import Storage

            client = Client()
            if self.endpoint:
                client.set_endpoint(self.endpoint)
            if self.project_id:
                client.set_project(self.project_id)
            if self.api_key:
                client.set_key(self.api_key)

            self._client = client
            self._storage = Storage(client)
        return self._storage

    async def upload_markdown(
        self,
        crawl_id: str,
        fingerprint: str,
        markdown_text: str,
    ) -> str:
        """
        Upload raw Markdown text to the Appwrite Storage bucket.

        Parameters
        ----------
        crawl_id:
            Crawl namespace identifier.
        fingerprint:
            64-char SHA-256 fingerprint of the canonical URL.
        markdown_text:
            The raw Markdown text content to persist.

        Returns
        -------
        str
            The Appwrite File ID for the stored object.
        """
        if not self._require_configured("upload markdown"):
            return ""

        # Construct a safe Appwrite file ID (<= 36 chars, alphanumeric/._-)
        file_id = f"md_{fingerprint[:32]}"
        filename = f"{fingerprint[:16]}.md"
        data_bytes = markdown_text.encode("utf-8")

        return await self._upload_via_executor(
            "upload_markdown", file_id, filename, data_bytes, "text/markdown"
        )

    async def upload_html(
        self,
        crawl_id: str,
        fingerprint: str,
        html_text: str,
    ) -> str:
        """Upload the original fetched HTML as a separately identified artifact."""
        if not html_text:
            return ""
        if not self._require_configured("upload HTML"):
            return ""
        file_id = f"html_{fingerprint[:31]}"
        filename = f"{fingerprint[:16]}.html"
        return await self._upload_via_executor(
            "upload_html", file_id, filename, html_text.encode("utf-8"), "text/html"
        )

    async def upload_screenshot(
        self,
        crawl_id: str,
        fingerprint: str,
        image_bytes: bytes,
    ) -> str:
        """
        Upload screenshot PNG bytes to Appwrite Storage.
        """
        if not self._require_configured("upload screenshot"):
            return ""

        file_id = f"shot_{fingerprint[:30]}"
        filename = f"{fingerprint[:16]}.png"

        return await self._upload_via_executor(
            "upload_screenshot", file_id, filename, image_bytes, "image/png"
        )

    async def upload_json_payload(
        self,
        crawl_id: str,
        fingerprint: str,
        suffix: str,
        data: Any,
    ) -> str:
        """
        Upload oversized JSON payload (hydration / XHR dump > 16 KB) to Appwrite Storage.
        """
        if not self._require_configured("upload JSON payload"):
            return ""

        import json

        # e.g., "hyd_" + 30 chars or "xhr_" + 30 chars
        prefix = suffix[:3] + "_"
        file_id = f"{prefix}{fingerprint[:31]}"
        filename = f"{fingerprint[:16]}_{suffix}.json"
        json_bytes = json.dumps(data, default=str).encode("utf-8")

        return await self._upload_via_executor(
            "upload_json_payload", file_id, filename, json_bytes, "application/json"
        )

    async def upload_bytes(
        self,
        file_id: str,
        filename: str,
        data_bytes: bytes,
        mime_type: str = "application/octet-stream",
    ) -> str:
        """
        Upload arbitrary binary data to Appwrite Storage.
        """
        if not self._require_configured("upload bytes"):
            return ""

        return await self._upload_via_executor(
            "upload_bytes", file_id, filename, data_bytes, mime_type
        )

    async def download_bytes(self, file_id: str) -> bytes:
        """Download an artifact through Appwrite without exposing credentials."""
        if not self.bucket_id or not self.api_key or not self.project_id:
            raise RuntimeError("Appwrite storage is not configured.")
        loop = asyncio.get_event_loop()
        try:
            return await loop.run_in_executor(None, self._sync_download, file_id)
        except Exception as exc:
            from app.observability import emit_event

            emit_event(
                "ERROR", "appwrite", "appwrite_download_failed",
                "Appwrite download failed.",
                details={
                    "operation": "download",
                    "file_id_prefix": file_id[:8],
                    "error_class": type(exc).__name__,
                },
            )
            raise

    def _sync_download(self, file_id: str) -> bytes:
        storage = self._get_storage()
        return bytes(
            storage.get_file_download(
                bucket_id=self.bucket_id,
                file_id=file_id,
            )
        )

    def _sync_upload(
        self,
        file_id: str,
        filename: str,
        data_bytes: bytes,
        mime_type: str,
    ) -> str:
        """Synchronous worker executed in executor thread."""
        from appwrite.input_file import InputFile
        from appwrite.exception import AppwriteException

        storage = self._get_storage()
        input_file = InputFile.from_bytes(data_bytes, filename=filename, mime_type=mime_type)

        try:
            result = storage.create_file(
                bucket_id=self.bucket_id,
                file_id=file_id,
                file=input_file,
            )
            return self._extract_file_id(result, file_id)
        except AppwriteException as exc:
            # If file already exists (HTTP 409), delete and recreate idempotently
            if exc.code == 409:
                try:
                    storage.delete_file(bucket_id=self.bucket_id, file_id=file_id)
                    result = storage.create_file(
                        bucket_id=self.bucket_id,
                        file_id=file_id,
                        file=input_file,
                    )
                    return self._extract_file_id(result, file_id)
                except Exception as retry_exc:
                    log.error("[STORAGE] Overwrite failed for %s: %s", file_id, retry_exc)
                    raise
            log.error("[STORAGE] Appwrite upload error for %s: %s", file_id, exc)
            raise

    @staticmethod
    def _extract_file_id(result: Any, default_id: str) -> str:
        """Extract file ID safely across dictionary or Pydantic File model responses."""
        if hasattr(result, "id") and getattr(result, "id"):
            return getattr(result, "id")
        if isinstance(result, dict) and "$id" in result:
            return result["$id"]
        if hasattr(result, "get") and callable(result.get):
            try:
                return result.get("$id", default_id)
            except Exception:
                pass
        return default_id


# Global singleton storage client instance
storage_client = AppwriteStorageClient()
