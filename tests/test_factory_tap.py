"""Verify DashboardTapSink is always appended to the sink list by _build_sinks."""

from __future__ import annotations

from ingestion.core.models import IngestionConfig
from ingestion.factory import _build_sinks
from ingestion.sinks.dashboard_tap import DashboardTapSink


def test_dashboard_tap_sink_in_sinks() -> None:
    config = IngestionConfig()  # all-defaults: no DuckDB, Postgres, Kafka, Redis, HttpNotify
    sinks = _build_sinks(config)
    assert any(isinstance(s, DashboardTapSink) for s in sinks), (
        "DashboardTapSink must always be present in the sinks list"
    )


def test_dashboard_tap_sink_is_last() -> None:
    """DashboardTapSink should be appended unconditionally at the end."""
    config = IngestionConfig()
    sinks = _build_sinks(config)
    assert isinstance(sinks[-1], DashboardTapSink)
