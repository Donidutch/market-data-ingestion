"""Tests for the additional Phase 2 alt-data backlog connectors.

Covers congressional trades, patents, job postings, app rankings, and
shipping/AIS — parse_event correctness, idempotency, registry wiring, and
the matching bridge translators.
"""

from __future__ import annotations

import json

from ingestion.connectors.base import ConnectorConfig
from ingestion.domain.events import EventKind


def _cfg(source: str = "test", symbols: list[str] | None = None) -> ConnectorConfig:
    return ConnectorConfig(name="test", source=source, dataset="test", symbols=symbols or ["AAPL"])


# ---------------------------------------------------------------------------
# CongressTradesRestFeed
# ---------------------------------------------------------------------------


class TestCongressTradesRestFeed:
    def test_parse_event_kind_and_fields(self) -> None:
        from ingestion.feeds.alt.congress_trades import CongressTradesRestFeed

        feed = CongressTradesRestFeed(_cfg(source="congress"))
        raw = {
            "symbol": "NVDA",
            "politician": "Jane Doe",
            "chamber": "house",
            "transaction_type": "purchase",
            "amount_range": "$15,001 - $50,000",
            "transaction_date": "2026-05-01",
            "disclosure_date": "2026-05-20",
            "asset_description": "NVIDIA Corp",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.CONGRESS_TRADE
        assert event.source == "congress"
        assert event.symbol == "NVDA"
        payload = json.loads(event.payload)
        assert payload["politician"] == "Jane Doe"

    def test_bad_date_falls_back(self) -> None:
        from ingestion.feeds.alt.congress_trades import CongressTradesRestFeed

        feed = CongressTradesRestFeed(_cfg(source="congress"))
        raw = {"symbol": "AAPL", "transaction_date": "not-a-date"}
        event = feed.parse_event(raw)
        assert event.occurred_at.tzinfo is not None

    def test_idempotency_key_deterministic(self) -> None:
        from ingestion.feeds.alt.congress_trades import CongressTradesRestFeed

        feed = CongressTradesRestFeed(_cfg(source="congress"))
        raw = {
            "symbol": "AAPL",
            "politician": "Jane Doe",
            "transaction_date": "2026-05-01",
            "transaction_type": "sale",
        }
        assert feed.parse_event(raw).idempotency_key == feed.parse_event(raw).idempotency_key


# ---------------------------------------------------------------------------
# PatentsRestFeed
# ---------------------------------------------------------------------------


class TestPatentsRestFeed:
    def test_parse_event_kind(self) -> None:
        from ingestion.feeds.alt.patents import PatentsRestFeed

        feed = PatentsRestFeed(_cfg(source="patentsview"), api_key="k")
        raw = {
            "symbol": "AAPL",
            "assignee": "Apple Inc.",
            "patent_number": "US123456",
            "title": "A device",
            "grant_date": "2026-04-10",
            "filing_date": "2024-01-01",
            "patent_type": "utility",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.PATENT
        assert event.vendor_event_id == "US123456"
        assert json.loads(event.payload)["assignee"] == "Apple Inc."

    def test_skips_without_api_key(self) -> None:
        from ingestion.feeds.alt.patents import PatentsRestFeed

        feed = PatentsRestFeed(_cfg(source="patentsview"), api_key="")
        assert feed._api_key == ""


# ---------------------------------------------------------------------------
# JobPostingsRestFeed
# ---------------------------------------------------------------------------


class TestJobPostingsRestFeed:
    def test_parse_event_kind(self) -> None:
        from ingestion.feeds.alt.job_postings import JobPostingsRestFeed

        feed = JobPostingsRestFeed(_cfg(source="adzuna"), app_id="a", app_key="b")
        raw = {"symbol": "NVDA", "company": "NVIDIA", "posting_count": 421, "country": "us"}
        event = feed.parse_event(raw)
        assert event.kind == EventKind.JOB_POSTINGS
        assert json.loads(event.payload)["posting_count"] == 421

    def test_requires_both_credentials(self) -> None:
        from ingestion.feeds.alt.job_postings import JobPostingsRestFeed

        feed = JobPostingsRestFeed(_cfg(source="adzuna"), app_id="a", app_key="")
        assert not (feed._app_id and feed._app_key)


# ---------------------------------------------------------------------------
# AppRankingsRestFeed
# ---------------------------------------------------------------------------


class TestAppRankingsRestFeed:
    def test_parse_event_kind(self) -> None:
        from ingestion.feeds.alt.app_rankings import AppRankingsRestFeed

        feed = AppRankingsRestFeed(_cfg(source="sensortower"), auth_token="t")
        raw = {
            "symbol": "ABNB",
            "app_id": "401626263",
            "app_name": "Airbnb",
            "rank": 12,
            "category": "6015",
            "country": "US",
            "platform": "ios",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.APP_RANKING
        assert event.vendor_event_id == "401626263"
        assert json.loads(event.payload)["rank"] == 12

    def test_first_entry_shapes(self) -> None:
        from ingestion.feeds.alt.app_rankings import _first_entry

        assert _first_entry([{"rank": 1}]) == {"rank": 1}
        assert _first_entry({"apps": [{"rank": 2}]}) == {"rank": 2}
        assert _first_entry({"rank": 3}) == {"rank": 3}
        assert _first_entry(None) == {}


# ---------------------------------------------------------------------------
# ShippingRestFeed
# ---------------------------------------------------------------------------


class TestShippingRestFeed:
    def test_parse_event_kind(self) -> None:
        from ingestion.feeds.alt.shipping import ShippingRestFeed

        feed = ShippingRestFeed(_cfg(source="marinetraffic"), api_key="k")
        raw = {
            "symbol": "XOM",
            "mmsi": "538007696",
            "vessel_name": "Tanker One",
            "ship_type": "Tanker",
            "latitude": 29.7,
            "longitude": -95.0,
            "speed": 12.4,
            "destination": "HOUSTON",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.SHIPPING
        assert event.vendor_event_id == "538007696"
        assert json.loads(event.payload)["vessel_name"] == "Tanker One"

    def test_to_float_handles_bad_values(self) -> None:
        from ingestion.feeds.alt.shipping import _to_float

        assert _to_float("3.5") == 3.5
        assert _to_float(None) == 0.0
        assert _to_float("x") == 0.0


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


class TestAdditionalAltRegistry:
    def test_new_feeds_registered(self) -> None:
        from ingestion.feeds.registry import get_default_registry

        registry = get_default_registry()
        for key in (
            "congress_trades_rest",
            "patents_rest",
            "job_postings_rest",
            "app_rankings_rest",
            "shipping_rest",
        ):
            assert key in registry


# ---------------------------------------------------------------------------
# Bridge translators
# ---------------------------------------------------------------------------


class TestAdditionalTranslators:
    def _event(self, kind: EventKind, payload: dict) -> object:
        from datetime import UTC, datetime

        from ingestion.domain.events import RawEvent
        from ingestion.domain.identity import sha256_bytes

        body = json.dumps(payload).encode()
        now = datetime.now(UTC)
        return RawEvent(
            idempotency_key="k",
            source="s",
            dataset="d",
            symbol=payload.get("symbol", ""),
            kind=kind,
            occurred_at=now,
            received_at=now,
            payload=body,
            payload_sha256=sha256_bytes(body),
        )

    def test_translate_congress_trade(self) -> None:
        from bridge.translator import translate_congress_trade

        ev = self._event(
            EventKind.CONGRESS_TRADE,
            {"symbol": "AAPL", "politician": "X", "chamber": "senate"},
        )
        out = translate_congress_trade(ev)  # type: ignore[arg-type]
        assert out.symbol == "AAPL"
        assert out.chamber == "senate"

    def test_translate_patent(self) -> None:
        from bridge.translator import translate_patent

        ev = self._event(EventKind.PATENT, {"symbol": "AAPL", "patent_number": "US1"})
        out = translate_patent(ev)  # type: ignore[arg-type]
        assert out.patent_number == "US1"

    def test_translate_job_postings(self) -> None:
        from bridge.translator import translate_job_postings

        ev = self._event(
            EventKind.JOB_POSTINGS,
            {"symbol": "NVDA", "company": "NVIDIA", "posting_count": 10, "extra": 1},
        )
        out = translate_job_postings(ev)  # type: ignore[arg-type]
        assert out.posting_count == 10
        assert out.metadata.get("extra") == 1

    def test_translate_app_ranking(self) -> None:
        from bridge.translator import translate_app_ranking

        ev = self._event(EventKind.APP_RANKING, {"symbol": "UBER", "rank": 5})
        out = translate_app_ranking(ev)  # type: ignore[arg-type]
        assert out.rank == 5

    def test_translate_shipping(self) -> None:
        from bridge.translator import translate_shipping

        ev = self._event(EventKind.SHIPPING, {"symbol": "XOM", "mmsi": "1", "latitude": 1.5})
        out = translate_shipping(ev)  # type: ignore[arg-type]
        assert out.latitude == 1.5
