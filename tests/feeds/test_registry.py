from __future__ import annotations

import pytest

from ingestion.connectors.base import BaseConnector
from ingestion.feeds.registry import FeedRegistry


class _FakeConnector(BaseConnector):
    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def _produce(self):  # type: ignore[override]
        return
        yield  # make it a generator


def test_register_and_get() -> None:
    registry = FeedRegistry()
    registry.register("fake", _FakeConnector)
    cls = registry.get("fake")
    assert cls is _FakeConnector


def test_get_unknown_raises_key_error() -> None:
    registry = FeedRegistry()
    with pytest.raises(KeyError, match="unknown_type"):
        registry.get("unknown_type")


def test_registered_types_returns_sorted() -> None:
    registry = FeedRegistry()
    registry.register("zzz", _FakeConnector)
    registry.register("aaa", _FakeConnector)
    types = registry.registered_types()
    assert types == sorted(types)
    assert "aaa" in types
    assert "zzz" in types


def test_contains() -> None:
    registry = FeedRegistry()
    registry.register("x", _FakeConnector)
    assert "x" in registry
    assert "y" not in registry


def test_overwrite_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    import logging

    registry = FeedRegistry()
    registry.register("dup", _FakeConnector)
    with caplog.at_level(logging.WARNING, logger="ingestion.feeds.registry"):
        registry.register("dup", _FakeConnector)
    assert any("Overwriting" in r.message for r in caplog.records)


def test_default_registry_has_builtins() -> None:
    # Import a fresh registry to avoid singleton pollution between test runs
    from ingestion.feeds.registry import FeedRegistry, _register_builtins

    r = FeedRegistry()
    _register_builtins(r)
    assert "jsonl_local" in r
    assert "alpaca_bars_ws" in r
    assert "alpaca_news_ws" in r
    assert "yahoo_news_rest" in r
    assert "earnings_rest" in r
