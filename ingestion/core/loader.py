from __future__ import annotations

import os
import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import yaml

from ingestion.core.models import IngestionConfig

if TYPE_CHECKING:
    from pathlib import Path

_ENV_RE = re.compile(r"\$\{([^}]+)\}")


def _expand_one(match: re.Match[str]) -> str:
    """Expand a single ``${VAR}`` or ``${VAR:-default}`` match.

    Without ``:-``, an unset var leaves the placeholder untouched (existing
    behavior). With ``:-``, an unset var resolves to the given default —
    several shipped configs (e.g. ``alt_data_service.yaml``'s DuckDB path)
    rely on this bash-style fallback syntax.
    """
    expr = match.group(1)
    if ":-" in expr:
        var_name, default = expr.split(":-", 1)
        return os.environ.get(var_name, default)
    return os.environ.get(expr, match.group(0))


def _expand_env(value: Any) -> Any:
    """Recursively expand ``${VAR}`` / ``${VAR:-default}`` placeholders using ``os.environ``."""
    if isinstance(value, str):
        return _ENV_RE.sub(_expand_one, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(item) for item in value]
    return value


def load_config(path: Path) -> IngestionConfig:
    """Load and validate config from YAML file, expanding ``${VAR}`` env placeholders."""
    with path.open() as f:
        raw = yaml.safe_load(f)
    raw = _expand_env(raw)
    ingestion_block = _normalize_legacy_config(raw.get("ingestion", raw))
    return IngestionConfig.model_validate(ingestion_block)


def _normalize_legacy_config(config: dict[str, object] | None) -> dict[str, object]:
    """Translate legacy ingestion YAML into the current strict schema."""
    if not isinstance(config, dict):
        return {}

    normalized = dict(config)

    storage = normalized.pop("storage", None)
    if "sinks" not in normalized and isinstance(storage, Mapping):
        backend = str(storage.get("backend", "duckdb"))
        sinks: dict[str, object] = {}
        if backend == "duckdb":
            sinks["duckdb"] = {
                "enabled": True,
                "path": storage.get("path", "./data/ingestion.duckdb"),
            }
        elif backend == "postgres":
            sinks["postgres"] = {
                "enabled": True,
                "dsn": storage.get("dsn"),
            }
        elif backend == "kafka":
            sinks["kafka"] = {
                "enabled": True,
                "bootstrap_servers": storage.get("bootstrap_servers", "localhost:9092"),
                "topic_prefix": storage.get("topic_prefix", "ingestion"),
            }
        normalized["sinks"] = sinks

    feeds = normalized.get("feeds")
    if isinstance(feeds, list):
        normalized["feeds"] = [_normalize_legacy_feed(feed) for feed in feeds]

    return normalized


def _normalize_legacy_feed(feed: object) -> object:
    """Convert one legacy feed entry to the current field names."""
    if not isinstance(feed, dict):
        return feed

    normalized = dict(feed)
    if "interval" in normalized and "poll_interval_s" not in normalized:
        interval_val = normalized["interval"]
        if isinstance(interval_val, (int, float)):
            normalized["poll_interval_s"] = normalized.pop("interval")
        # else: string like "1d" / "1h" is a bar resolution — leave as extra field
    else:
        normalized.pop("interval", None)

    normalized.pop("days_after", None)
    normalized.pop("quarter", None)
    return normalized
