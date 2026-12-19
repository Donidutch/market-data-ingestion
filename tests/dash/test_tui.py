from __future__ import annotations

from datetime import UTC, datetime

from ingestion.dash.tui import DashApp


class _FakeClient:
    async def get_health(self):
        return {"status": "running", "uptime_s": 0.0, "version": "test"}

    async def get_feeds(self):
        return {"data": [{"name": "rss_news", "status": "poll"}]}

    async def get_sinks(self):
        return {"sinks": [{"name": "dashboard_tap", "ok": True, "detail": "0 subs"}]}

    async def get_recent(self, n=200):
        return {
            "events": [
                {
                    "seq": 7,
                    "ts": datetime(2025, 1, 1, 9, 58, tzinfo=UTC).isoformat(),
                    "kind": "news",
                    "symbol": "TSLA",
                    "source": "rss_news",
                    "summary": "Tesla cuts prices",
                    "payload": {"headline": "Tesla cuts prices"},
                }
            ]
        }

    async def stream_events(self):
        if False:
            yield {}  # async generator that yields nothing


async def test_tui_boots_and_polls():
    app = DashApp("http://x", client=_FakeClient())
    async with app.run_test() as pilot:
        await pilot.pause()
        await pilot.pause()
    assert any(s["name"] == "dashboard_tap" for s in app._state.sinks)
    assert any(f["name"] == "rss_news" for f in app._state.feeds)
    assert "7" in app._events
