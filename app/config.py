"""
app/config.py
=============
Pydantic-driven configuration for the distributed crawler.

All settings are read from environment variables or a ``.env`` file.
Misconfiguration surfaces immediately at import time with a clear error.

Proxy fields accept comma-separated URL strings:

    DATACENTER_PROXIES=http://u:p@host1:8080,http://u:p@host2:8080
    RESIDENTIAL_PROXIES=http://u:p@host1:9090,http://u:p@host2:9090

``DATACENTER_PROXIES`` → ``List[str]`` for ``FetcherSession``'s ``ProxyRotator``.
``RESIDENTIAL_PROXIES`` → ``List[Dict[str, str]]`` for ``AsyncStealthySession``'s ``ProxyRotator``.
Both default to ``[]`` (graceful degradation to local IP) when absent or empty.
"""

from __future__ import annotations

from typing import Any, Dict, List
from urllib.parse import urlparse

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    REDIS_URL: str = "redis://localhost:6379/0"

    #: Identifies this crawl run's Redis key namespace.
    #: Every stream, set, lock, and counter key is prefixed with
    #: ``crawl:{CRAWL_ID}:``.  Workers and the orchestrator must share
    #: the same value to operate on the same crawl.
    CRAWL_ID: str = "default"

    WORKER_COUNT: int = 2
    GLOBAL_MAX_PAGES: int = 50
    MAX_PAGES_PER_RUN: int = 100
    MAX_DEPTH: int = 2

    #: Set to 0 to disable per-domain concurrency throttling.
    MAX_CONCURRENT_PER_DOMAIN: int = 2

    PEL_TIMEOUT_MS: int = 300_000
    MAX_RETRIES: int = 3

    HOSTNAME: str = ""

    # -----------------------------------------------------------------------
    # Database & Blob Storage (Phase 2)
    # -----------------------------------------------------------------------
    DATABASE_URL: str = ""
    DATABASE_LISTEN_URL: str = ""

    # -----------------------------------------------------------------------
    # API Authentication & Browser Access
    # -----------------------------------------------------------------------
    API_OPERATOR_USERNAME: str = ""
    API_OPERATOR_PASSWORD_HASH: str = ""
    API_TOKEN_SECRET: str = ""
    # Operator token lifetime in seconds. Read from the environment so
    # the value can change without a code change. Default 3600 (1 hour).
    # 48 hours (172800) is used during testing for ease of testing,
    # decided 29 Dec 2026; at deploy time set it back to 3600 (or
    # remove it) to revert to 1 hour, with no code change. The separate
    # NEXUS_EVAL_TOKEN stays as the machine-to-machine credential for
    # the golden-question runs.
    ACCESS_TOKEN_TTL_SECONDS: int = 3600
    # Long-lived evaluation token for the golden-question runs.
    # Accepted only as a bearer token on the retrieve and search
    # endpoints (see app/api/auth.py). Valid for 48 hours from
    # 29 Dec 2026; remove or rotate it after the evaluation window.
    # It is a secret and comes from the environment only, never
    # hard-coded. Empty means no evaluation token is configured.
    NEXUS_EVAL_TOKEN: str = ""
    API_CORS_ORIGINS: str = (
        "https://console.jouledynamics.me,"
        "http://localhost:5173,"
        "http://localhost:5174,"
        "https://nexus-audit-console-five.vercel.app"
    )
    ENABLE_EXPORT_FEATURES: bool = True

    APP_WRITE_PROJECT_ID: str = ""
    APP_WRITE_API_ENDPOINT: str = "https://cloud.appwrite.io/v1"
    APP_WRITE_API_KEY: str = ""
    APP_WRITE_BUCKET_ID: str = ""

    # -----------------------------------------------------------------------
    # Query layer embedding service (Phase 2)
    # -----------------------------------------------------------------------
    # Public Space endpoint for the BGE/reranker/NER service. The key is
    # a secret and comes from the environment only, never hard-coded.
    EMBEDDING_API_URL: str = "https://johnalbarkaibrahim-sentimentscope.hf.space"
    EMBEDDING_API_KEY: str = ""

    # -----------------------------------------------------------------------
    # Automatic embedding after persist (auto-embed step)
    # -----------------------------------------------------------------------
    # The embed worker takes one token per embedding-service request from
    # a global Redis bucket (embed:rate:minute), capped below the service
    # 60 requests a minute limit so live retrieval keeps headroom.
    EMBED_RATE_LIMIT_PER_MINUTE: int = 45
    # Transient embed failures are retried in stream this many times
    # (with backoff) before the job moves to the embed dead letter stream.
    EMBED_MAX_ATTEMPTS: int = 3

    # -----------------------------------------------------------------------
    # Ask coverage gate (Phase 3)
    # -----------------------------------------------------------------------
    # The reranked top chunk covers the question when its cross-encoder
    # score is above this threshold. Measured live 29 Dec 2026 from the
    # golden 10 (answered, lowest top score 2.50) and 8 unanswered
    # questions (highest top score -10.24): the value -4.0 sits near
    # the midpoint of the gap, with about 6 points of margin on both
    # sides. The code default is -4.0; set RERANK_RELEVANCE_THRESHOLD
    # in the environment to overwrite it, with no code change.
    RERANK_RELEVANCE_THRESHOLD: float = -4.0

    # -----------------------------------------------------------------------
    # LLM (Groq chat completions)
    # -----------------------------------------------------------------------
    # The backend's LLM client. Added to replace the regex question
    # splitting in multi-hop reasoning, which John rejected: a regex
    # split is a prototype that works as a demo and fails in the
    # real world. The LLM splits the question into sub-questions
    # only; it never writes the answer. The model and key come from
    # the environment only, never hard-coded. The key is a secret and
    # is never printed or logged. Empty key means the LLM is not
    # configured and callers fall back to single-hop. The provider
    # is Groq (OpenAI-compatible, https://api.groq.com/openai/v1).
    # The primary model is openai/gpt-oss-20b; the fallback model,
    # used once when the primary returns 404 (model not found) or
    # 429 (rate limit, after waiting the retry-after once), is
    # qwen/qwen3.8-27b. Both are on the Groq free tier: RPM 10, RPD
    # 100, TPM 8K, TPD 200K per model, so the two together give 200
    # LLM calls a day. Never use a paid model.
    GROQ_API_URL: str = "https://api.groq.com/openai/v1"
    GROQ_API_KEY: str = ""
    GROQ_MODEL: str = "openai/gpt-oss-20b"
    GROQ_FALLBACK_MODEL: str = "qwen/qwen3.8-27b"

    # The token budget for the enrichment rewrite (Stage 5). The
    # rewrite is a short search query, so it needs few tokens for the
    # output. But the model is gpt-oss-20b, a reasoning model, and its
    # reasoning tokens count toward max_tokens. At 128 the rewrite
    # returned an empty message live four times in a row on 29 Dec
    # 2026, while the decomposition call at 256 worked. The budget is
    # 512, double the decomposition budget, so the model has ample
    # room to reason and still produce the rewritten query. The code
    # default is 512; set ENRICHMENT_MAX_TOKENS in the environment
    # to overwrite it, with no code change.
    ENRICHMENT_MAX_TOKENS: int = 512

    # -----------------------------------------------------------------------
    # Observability: Langfuse tracing and OpenTelemetry (Stage 2)
    # -----------------------------------------------------------------------
    # Langfuse is the store for model-call traces: every LLM,
    # embedding, rerank and NER call is recorded there with its
    # model, inputs, outputs, latency, tokens and status. The keys
    # come from the environment only, never hard-coded. The secret
    # key is never printed or logged. When either key is empty,
    # tracing is off and every tracing call is a no-op, so the API
    # works exactly as before. TRACING_ENABLED lets tracing be
    # switched off without removing the keys.
    LANGFUSE_PUBLIC_KEY: str = ""
    LANGFUSE_SECRET_KEY: str = ""
    LANGFUSE_BASE_URL: str = "https://cloud.langfuse.com"
    TRACING_ENABLED: bool = True

    # -----------------------------------------------------------------------
    # Audit & Screenshot Settings (Phase 3 & 4)
    # -----------------------------------------------------------------------
    SCREENSHOT_ENABLED: bool = False
    SCREENSHOT_FULL_PAGE: bool = True
    NETWORK_IDLE_TIMEOUT_MS: int = 3000
    PAGE_SETTLE_DELAY_MS: int = 0
    DYNAMIC_INTERACTION_ENABLED: bool = True
    DYNAMIC_MAX_SCROLL_STEPS: int = 12
    DYNAMIC_MAX_INTERACTIONS: int = 40
    DYNAMIC_SETTLE_MS: int = 500

    DATACENTER_PROXIES: Any = ""
    RESIDENTIAL_PROXIES: Any = ""

    # -----------------------------------------------------------------------
    # GitHub Actions Dispatch Settings (Phase 8)
    # -----------------------------------------------------------------------
    GITHUB_REPO: str = "JohnJodinho/nexus-audit-crawler"
    GITHUB_TOKEN: str = ""
    GITHUB_WORKFLOW_FILE: str = "crawler_dispatch.yml"

    @property
    def api_cors_origins(self) -> List[str]:
        """Return the explicitly configured browser origins."""
        return [origin.strip() for origin in self.API_CORS_ORIGINS.split(",") if origin.strip()]

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        extra="ignore",
    )

    @field_validator("DATACENTER_PROXIES", mode="before")
    @classmethod
    def parse_datacenter_proxies(cls, v: Any) -> List[str]:
        """Parse a comma-separated proxy string into ``List[str]``."""
        if not v:
            return []
        return [p.strip() for p in str(v).split(",") if p.strip()]

    @field_validator("RESIDENTIAL_PROXIES", mode="before")
    @classmethod
    def parse_residential_proxies(cls, v: Any) -> List[Dict[str, str]]:
        """Parse a comma-separated proxy string into Playwright proxy dicts."""
        if not v:
            return []

        result: List[Dict[str, str]] = []
        for raw in str(v).split(","):
            raw = raw.strip()
            if not raw:
                continue
            parsed = urlparse(raw)
            server = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"
            result.append(
                {
                    "server": server,
                    "username": parsed.username or "",
                    "password": parsed.password or "",
                }
            )
        return result


settings = Settings()
