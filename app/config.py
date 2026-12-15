"""环境变量配置(pydantic-settings)。全部项有默认值,见 .env.example。"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    host: str = "0.0.0.0"
    port: int = 8000

    duckdb_threads: int = 8
    memory_limit: str = "512MB"

    pool_size: int = 4
    workers: int = 2

    max_rows: int = 1000
    max_rows_hard: int = 10000

    query_timeout_s: float = 300.0
    sql_sync_timeout_s: float = 30.0

    cache_ttl_s: float = 60.0
    job_result_rows_cap: int = 100000

    auth_token: str = ""
    self_check: bool = True

    rate_limit_per_min: int = 60
    rate_limit_burst: int = 10

    shard_catalog_ttl_s: float = 600.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
