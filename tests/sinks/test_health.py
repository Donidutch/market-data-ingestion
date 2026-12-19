from __future__ import annotations

from ingestion.sinks.http_notify import HttpNotifySink
from ingestion.sinks.stream import InMemoryStreamSink


def test_http_notify_health_reports_open_circuit():
    sink = HttpNotifySink(gateway_url="http://127.0.0.1:65000", circuit_threshold=1)
    sink._on_unreachable("/engine/news-notify", RuntimeError("down"))
    h = sink.health()
    assert h["name"] == "http_notify"
    assert h["ok"] is False
    assert "OPEN" in h["detail"]


def test_http_notify_health_ok_when_closed():
    sink = HttpNotifySink(gateway_url="http://127.0.0.1:65000")
    h = sink.health()
    assert h["ok"] is True


def test_stream_health_reports_qsize():
    sink = InMemoryStreamSink(maxsize=10)
    h = sink.health()
    assert h["name"] == "stream"
    assert h["detail"] == "q:0"
