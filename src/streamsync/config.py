"""Application settings loaded from environment variables."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration for StreamSync."""

    model_config = SettingsConfigDict(
        env_prefix="STREAMSYNC_",
        env_file=".env",
        extra="ignore",
    )

    app_name: str = "StreamSync"
    database_url: str = "sqlite+aiosqlite:///./streamsync.db"
    data_dir: Path = Field(default=Path("./data"))
    webhook_timeout_seconds: float = 5.0
    webhook_max_retries: int = 3
    webhook_retry_backoff_seconds: float = 0.05
    default_batch_size: int = 100
    default_max_concurrency: int = 4
    default_dedup_window_seconds: int = 86_400
    host: str = "0.0.0.0"
    port: int = 8000


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached process-wide settings."""
    return Settings()


def reset_settings_cache() -> None:
    """Clear cached settings (used by tests)."""
    get_settings.cache_clear()
