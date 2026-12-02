import os
from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

REPO_ROOT = Path(__file__).resolve().parents[3]
CONFIG_YAML_PATH = REPO_ROOT / "config" / "project.yaml"
RESULTS_DIR = REPO_ROOT / "results"


def _default_pg_url() -> str:
    pg_user = os.environ.get("PGUSER") or os.environ.get("USER") or "postgres"
    return f"postgresql+psycopg2://{pg_user}@localhost:5432/hcmc_traffic"


class Settings(BaseSettings):
    app_name: str = "HCMC Traffic Analytics Platform (CO5135)"
    app_version: str = "1.0.0"
    app_env: str = "development"

    # PostgreSQL serving store (populated by Spark Structured Streaming speed layer).
    # Override via DATABASE_URL in .env (do not commit .env).
    database_url: str = _default_pg_url()

    model_config = SettingsConfigDict(
        env_file=(str(REPO_ROOT / ".env"), str(REPO_ROOT / "backend" / ".env")),
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    return Settings()
