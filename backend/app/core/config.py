from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "HCMC Real-Time Traffic Congestion Platform"
    app_version: str = "1.0.0"
    app_env: str = "development"

    # Defaults to local SQLite for zero-friction standalone testing;
    # Docker Compose injects PostgreSQL + PostGIS via DATABASE_URL.
    database_url: str = "sqlite:///./hcmc_traffic_demo.db"
    redis_url: str = ""
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic_raw: str = "bus-gps-raw"

    enable_auto_replay: bool = True
    default_scenario: str = "weekday_rush"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()
