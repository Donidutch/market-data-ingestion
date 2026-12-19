from __future__ import annotations

from datetime import UTC, datetime

from ingestion.domain.identity import compute_key, sha256_bytes, stable_json


def test_stable_json_sorts_keys() -> None:
    a = stable_json({"b": 2, "a": 1})
    b = stable_json({"a": 1, "b": 2})
    assert a == b


def test_stable_json_handles_nested() -> None:
    result = stable_json({"outer": {"z": 1, "a": 2}})
    assert '"a":2' in result.replace(" ", "")


def test_sha256_bytes_deterministic() -> None:
    h1 = sha256_bytes(b"hello")
    h2 = sha256_bytes(b"hello")
    assert h1 == h2
    assert len(h1) == 64


def test_compute_key_deterministic() -> None:
    ts = datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)
    k1 = compute_key(
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        occurred_at=ts,
        payload_sha256="abc123",
    )
    k2 = compute_key(
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        occurred_at=ts,
        payload_sha256="abc123",
    )
    assert k1 == k2
    assert len(k1) == 64


def test_compute_key_different_for_different_inputs() -> None:
    ts = datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)
    k1 = compute_key(
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        occurred_at=ts,
        payload_sha256="abc",
    )
    k2 = compute_key(
        source="alpaca",
        dataset="bars",
        symbol="MSFT",
        occurred_at=ts,
        payload_sha256="abc",
    )
    assert k1 != k2


def test_compute_key_with_optional_fields() -> None:
    ts = datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)
    k1 = compute_key(source="s", dataset="d", symbol="X", occurred_at=ts, payload_sha256="h")
    k2 = compute_key(
        source="s",
        dataset="d",
        symbol="X",
        occurred_at=ts,
        payload_sha256="h",
        vendor_event_id="vid-1",
    )
    assert k1 != k2
