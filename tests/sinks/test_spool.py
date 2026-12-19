from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import sha256_bytes
from ingestion.sinks.spool import SpoolSink
from ingestion.sinks.stream import InMemoryStreamSink

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(symbol: str = "AAPL", offset: int = 0) -> RawEvent:
    payload = f'{{"symbol":"{symbol}","i":{offset}}}'.encode()
    now = datetime.now(UTC)
    return RawEvent(
        idempotency_key=f"key-{symbol}-{offset}",
        source="test",
        dataset="bars",
        symbol=symbol,
        kind=EventKind.BAR,
        occurred_at=now,
        received_at=now,
        payload=payload,
        payload_sha256=sha256_bytes(payload),
    )


async def test_write_creates_spool_file(tmp_path: Path) -> None:
    spool = SpoolSink(spool_path=tmp_path / "spool.jsonl")
    event = _make_event()
    await spool.write(event)
    assert (tmp_path / "spool.jsonl").exists()
    lines = (tmp_path / "spool.jsonl").read_text().strip().splitlines()
    assert len(lines) == 1


async def test_write_multiple_events(tmp_path: Path) -> None:
    spool = SpoolSink(spool_path=tmp_path / "spool.jsonl")
    for i in range(5):
        await spool.write(_make_event(offset=i))
    lines = (tmp_path / "spool.jsonl").read_text().strip().splitlines()
    assert len(lines) == 5


async def test_replay_drains_to_sink(tmp_path: Path) -> None:
    spool = SpoolSink(spool_path=tmp_path / "spool.jsonl")
    events = [_make_event(offset=i) for i in range(3)]
    for ev in events:
        await spool.write(ev)

    target = InMemoryStreamSink()
    replayed = await spool.replay(target)

    assert replayed == 3
    assert target.qsize() == 3


async def test_replay_respects_cursor(tmp_path: Path) -> None:
    spool_path = tmp_path / "spool.jsonl"
    spool = SpoolSink(spool_path=spool_path)

    for i in range(4):
        await spool.write(_make_event(offset=i))

    target1 = InMemoryStreamSink()
    replayed1 = await spool.replay(target1)
    assert replayed1 == 4

    # Second replay on same spool instance — cursor advanced, nothing new
    target2 = InMemoryStreamSink()
    replayed2 = await spool.replay(target2)
    assert replayed2 == 0


async def test_replay_resumes_after_restart(tmp_path: Path) -> None:
    """New SpoolSink instance reads cursor from disk."""
    spool_path = tmp_path / "spool.jsonl"

    spool1 = SpoolSink(spool_path=spool_path)
    for i in range(3):
        await spool1.write(_make_event(offset=i))

    target1 = InMemoryStreamSink()
    await spool1.replay(target1)

    # Write one more event
    await spool1.write(_make_event(offset=99))

    # New instance should only replay the un-seen event
    spool2 = SpoolSink(spool_path=spool_path)
    target2 = InMemoryStreamSink()
    replayed = await spool2.replay(target2)
    assert replayed == 1


async def test_replay_empty_spool_returns_zero(tmp_path: Path) -> None:
    spool = SpoolSink(spool_path=tmp_path / "spool.jsonl")
    target = InMemoryStreamSink()
    replayed = await spool.replay(target)
    assert replayed == 0


async def test_spool_name() -> None:
    from pathlib import Path

    from ingestion.sinks.spool import SpoolSink

    spool = SpoolSink(spool_path=Path("/tmp/x.jsonl"))
    assert spool.name == "spool"
