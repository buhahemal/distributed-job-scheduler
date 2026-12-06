"""Environment-driven application settings."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    mongo_uri: str = "mongodb://mongo:27017/?replicaSet=rs0&directConnection=true"
    mongo_db: str = "datastride"
    lease_seconds: float = 30.0
    heartbeat_seconds: float = 10.0
    retry_base_seconds: float = 2.0
    retry_cap_seconds: float = 300.0
    default_timeout_seconds: int = 300
    poll_min_ms: int = 50
    poll_max_ms: int = 250
    worker_id: str = "worker-1"
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    # Optional per-tenant defaults for rate limiting (0 = disabled)
    default_max_concurrent_jobs: int = 0
    default_rate_limit_per_sec: float = 0.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
