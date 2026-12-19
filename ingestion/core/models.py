from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class _StrictBase(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class FeedConfig(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)

    name: str
    type: str
    symbols: list[str] = []
    path: str | None = None
    poll_interval_s: float = 60.0
    paper: bool = False
    days_before: int | None = None

    def to_connector_dict(self) -> dict[str, object]:
        return {"connector": self.model_dump()}


class PostgresSinkConfig(_StrictBase):
    enabled: bool = False
    dsn: str | None = None
    batch_size: int = 100
    flush_interval_s: float = 5.0


class DuckDbSinkConfig(_StrictBase):
    enabled: bool = False
    path: str = "./data/analytics.duckdb"
    batch_size: int = 50


class KafkaSinkConfig(_StrictBase):
    enabled: bool = False
    bootstrap_servers: str = "localhost:9092"
    topic_prefix: str = "ingestion"


class RedisSinkConfig(_StrictBase):
    enabled: bool = False
    url: str = "redis://localhost:6379/0"
    stream_prefix: str = "ingestion"
    maxlen: int = 10_000
    batch_size: int = 50


class SinksConfig(_StrictBase):
    postgres: PostgresSinkConfig = PostgresSinkConfig()
    duckdb: DuckDbSinkConfig = DuckDbSinkConfig()
    kafka: KafkaSinkConfig = KafkaSinkConfig()
    redis: RedisSinkConfig = RedisSinkConfig()


class QualityConfig(_StrictBase):
    freshness_threshold_s: float = 3600.0
    schema_drift_action: str = "warn"
    outlier_sigma: float = 4.0


class ApiConfig(_StrictBase):
    port: int = 8001
    log_level: str = "info"
    api_key: str | None = None


class IngestionConfig(_StrictBase):
    state_dir: str = "./data"
    feeds: list[FeedConfig] = []
    sinks: SinksConfig = SinksConfig()
    quality: QualityConfig = QualityConfig()
    api: ApiConfig = ApiConfig()
