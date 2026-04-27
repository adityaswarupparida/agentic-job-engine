from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    db_host: str = "localhost"
    db_port: int = 6432
    db_direct_port: int = 5432
    db_name: str = "pipeline"
    db_user: str = "pipeline"
    db_password: str = "pipeline_dev"
    db_pool_min_size: int = 5
    db_pool_max_size: int = 20

    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str = "minio"
    s3_secret_key: str = "minio_dev_password"
    s3_bucket: str = "pipeline-artifacts"
    s3_region: str = "us-east-1"

    heartbeat_interval_seconds: int = 10
    lease_duration_seconds: int = 30
    reaper_interval_seconds: int = 30

    admission_high_watermark: int = 10000
    admission_low_watermark: int = 8000

    max_attempts: int = 5
    backoff_base_seconds: int = 2
    backoff_jitter: float = 0.3

    @property
    def asyncpg_dsn(self) -> str:
        return (
            f"postgresql://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_port}/{self.db_name}"
        )

    @property
    def alembic_url(self) -> str:
        # Alembic uses sync psycopg2 and connects directly to Postgres,
        # bypassing pgbouncer (DDL needs session-level state).
        return (
            f"postgresql+psycopg2://{self.db_user}:{self.db_password}"
            f"@{self.db_host}:{self.db_direct_port}/{self.db_name}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
