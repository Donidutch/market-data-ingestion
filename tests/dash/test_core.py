from __future__ import annotations

import httpx

from ingestion.dash.core import DashClient, DashState


def test_rolling_rate_all_in_window():
    s = DashState()
    for i in range(10):
        s.on_event({"seq": i}, now=100.0 + i * 0.1)
    assert len(s.events) == 10
    assert s.ev_per_s == 2.0


def test_rolling_rate_drops_old():
    s = DashState()
    s.on_event({"seq": 1}, now=100.0)
    s.on_event({"seq": 2}, now=110.0)
    assert s.ev_per_s == 1 / 5


async def test_client_get_sinks_via_mock_transport():
    def handler(request):
        return httpx.Response(200, json={"sinks": [{"name": "dashboard_tap", "ok": True}]})

    client = DashClient("http://x", transport=httpx.MockTransport(handler))
    data = await client.get_sinks()
    assert data["sinks"][0]["name"] == "dashboard_tap"
