"""All settings live here. Each field can be overridden by an environment variable
with the same name in UPPER_CASE (for example KAFKA_BOOTSTRAP)."""
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- Kafka (events) ---
    kafka_bootstrap: str = "localhost:29092"
    kafka_partitions: int = 6        # caps how many orchestrator replicas can work in parallel
    kafka_replication: int = 1       # production: 3
    kafka_min_isr: int = 1           # production: 2

    # --- RabbitMQ (work) ---
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    queue_type: str = "quorum"       # quorum queues are replicated in a cluster
    prefetch_count: int = 4          # tasks one agent worker handles at the same time

    # --- State store and cache ---
    postgres_dsn: str = "postgresql://agents:agents@localhost:5432/agents"
    redis_url: str = "redis://localhost:6379/0"

    # --- Authentication ---
    auth_mode: str = "dev"           # "dev" (shared secret) or "oidc" (JWKS)
    jwt_secret: str = "dev-secret-change-me-at-least-32-bytes"
    oidc_jwks_url: str = ""
    oidc_issuer: str = ""
    oidc_audience: str = ""
    required_scope: str = "agents:invoke"

    # --- Edge protection ---
    rate_limit_per_minute: int = 30
    admission_max_queue_depth: int = 1000   # above this the gateway answers HTTP 429
    max_request_bytes: int = 64_000
    max_prompt_chars: int = 8_000

    # --- Budgets (stop runaway agent loops) ---
    max_hops: int = 6
    max_tokens_per_task: int = 1024
    max_tokens_per_request: int = 8_000
    request_timeout_s: int = 300
    task_timeout_s: int = 90
    task_max_attempts: int = 3
    retry_base_delay_s: float = 2.0

    # --- LLM ---
    llm_provider: str = "mock"       # "mock", "openai", or "anthropic"
    llm_model: str = "gpt-4o-mini"
    llm_fallback_model: str = ""
    anthropic_api_key: str = ""
    openai_api_key: str = ""
    moderation_provider: str = "none"  # "none" or "openai"
    openai_moderation_model: str = "omni-moderation-latest"
    llm_concurrency: int = 8         # simultaneous LLM calls per process (provider rate limits)
    llm_timeout_s: int = 60
    breaker_failures: int = 5
    breaker_reset_s: int = 30
    mock_fail_rate: float = 0.0

    # --- Misc ---
    metrics_port: int = 9100
    otlp_endpoint: str = ""
    outbox_poll_interval_s: float = 0.2


@lru_cache
def get_settings() -> Settings:
    return Settings()
