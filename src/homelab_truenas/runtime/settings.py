from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from homelab_truenas.runtime.secrets import get_secret_store


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    dry_run: bool = True
    data_dir: Path = Path("./data")
    sqlite_path: Path | None = None

    secrets_backend: str = "memory"  # memory | passwords | macos-keychain
    secrets_service: str = "homelab"

    llm_providers: list[str] = Field(default_factory=lambda: ["ollama", "anthropic"])
    ollama_api_base: str = "http://localhost:11434"
    ollama_model: str = "llama3.2"
    anthropic_api_key: str | None = None
    anthropic_model: str = "claude-sonnet-4-5"
    litellm_proxy_port: int = 4000

    truenas_url: str | None = None
    truenas_api_key: str | None = None

    qnap_path: str = "/"
    copy_dest_prefix: str = "/mnt/tank/imports"

    temporal_host: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "homelab"

    agent_service_host: str = "0.0.0.0"
    agent_service_port: int = 8083
    mcp_path: str = "/mcp"

    load_secrets: bool = True

    @model_validator(mode="after")
    def _apply_runtime(self) -> Settings:
        import os

        os.environ.setdefault("HOMELAB_SECRETS_BACKEND", self.secrets_backend)

        if self.load_secrets and self.secrets_backend != "memory":
            store = get_secret_store()
            for key in ("anthropic_api_key", "truenas_api_key"):
                val = store.get(key, service=self.secrets_service)
                if val:
                    object.__setattr__(self, key, val)

        if self.sqlite_path is None:
            object.__setattr__(self, "sqlite_path", self.data_dir / "memory.db")

        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()


def reset_settings() -> None:
    get_settings.cache_clear()
