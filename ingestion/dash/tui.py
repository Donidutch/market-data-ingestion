"""Textual TUI for the ingestion dashboard — feed-forward layout (A)."""

from __future__ import annotations

import argparse
import json
import time
from typing import Any, ClassVar

from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal
from textual.widgets import DataTable, Footer, Input, Static

from ingestion.dash.core import DashClient, DashState

KIND_COLOR: dict[str, str] = {
    "news": "yellow",
    "quote": "cyan",
    "bar": "cyan",
    "earnings": "green",
}


def _uptime(uptime_s: float) -> str:
    s = int(uptime_s)
    h, m = divmod(s // 60, 60)
    if h:
        return f"{h}h{m:02d}m"
    return f"{m}m{s % 60:02d}s"


def _feed_dot(status: str, name: str) -> str:
    if status in ("error", "stopped", "failed"):
        return "[red]●err[/red]"
    if status == "idle":
        return "[yellow]●idle[/yellow]"
    if status == "running":
        if "ws" in name or "stream" in name:
            return "[cyan]●live[/cyan]"
        return "[cyan]●poll[/cyan]"
    return "[dim]●[/dim]"


def _feeds_text(feeds: list[dict[str, Any]], rates: dict[str, float]) -> str:
    if not feeds:
        return "[dim]FEEDS\nno feeds[/dim]"
    lines = [f"[dim]{'FEEDS':<24} {'STATE':<12} RATE[/dim]"]
    for f in feeds:
        name = f.get("name", str(f))
        status = str(f.get("status", "")).lower()
        dot = _feed_dot(status, name)
        rate = rates.get(name, 0.0)
        rate_str = f"{rate:.0f}/s" if rate >= 1 else ("—" if rate == 0 else f"{rate * 60:.0f}/m")
        lines.append(f"{name:<24} {dot:<20} {rate_str}")
    return "\n".join(lines)


def _sinks_text(sinks: list[dict[str, Any]]) -> str:
    if not sinks:
        return "[dim]SINKS\nno sinks[/dim]"
    lines = [f"[dim]{'SINKS':<22} {'HEALTH':<14} DETAIL[/dim]"]
    for s in sinks:
        ok = bool(s.get("ok", True))
        dot = "[cyan]●ok[/cyan]" if ok else "[red]●OPEN[/red]"
        detail = s.get("detail", "")
        lines.append(f"{s.get('name', '?'):<22} {dot:<22} {detail}")
    return "\n".join(lines)


def _status_text(state: DashState, health: dict[str, Any], paused: bool = False) -> str:
    run = str(health.get("status", "running"))
    uptime_s = health.get("uptime_s")
    up_str = _uptime(float(uptime_s)) if uptime_s is not None else "—"
    evps = f"{state.ev_per_s:,.0f}"
    degraded = [s["name"] for s in state.sinks if not s.get("ok", True)]
    deg = f"  [red]{degraded[0]} ●OPEN[/red]" if degraded else ""
    pause_status = "  [yellow]⏸ PAUSED[/yellow]" if paused else ""
    return (
        f"[bold]INGESTION[/bold]  [cyan]{run}[/cyan]  up {up_str}  "
        f"[bold]{evps}[/bold] ev/s{pause_status}{deg}"
    )


class DashApp(App[None]):
    TITLE = "Ingestion"
    CSS = """
    #status  { height: 1; padding: 0 1; background: $panel; }
    #panels  { height: auto; max-height: 12; border-bottom: solid $panel; }
    #feeds   { width: 1fr; border-right: solid $panel; padding: 0 1; overflow: hidden; }
    #sinks   { width: 1fr; padding: 0 1; overflow: hidden; }
    DataTable { height: 1fr; }
    #search  { display: none; border-top: solid $panel; }
    #search.shown { display: block; }
    #inspector { height: 0; border-top: solid $accent; padding: 0 1; }
    #inspector.shown { height: 9; }
    """
    BINDINGS: ClassVar = [
        Binding("q", "quit", "Quit"),
        Binding("p", "toggle_pause", "Pause"),
        Binding("i", "inspect_row", "Inspect"),
        Binding("/", "open_search", "Search"),
        Binding("escape", "close_overlay", "Close", show=False),
    ]

    def __init__(self, url: str, *, client: DashClient | None = None) -> None:
        super().__init__()
        self._client = client or DashClient(url)
        self._state = DashState()
        self._health: dict[str, Any] = {}
        self._paused = False
        self._filter_kind: str | None = None
        self._filter_sym: str | None = None
        self._search_text: str = ""
        self._events: dict[str, dict[str, Any]] = {}
        self._prev_totals: dict[str, int] = {}
        self._feed_rates: dict[str, float] = {}
        self._last_poll: float = 0.0

    def compose(self) -> ComposeResult:
        yield Static("", id="status", markup=True)
        with Horizontal(id="panels"):
            yield Static("", id="feeds", markup=True)
            yield Static("", id="sinks", markup=True)
        table: DataTable[str] = DataTable(id="events", zebra_stripes=True, cursor_type="row")
        table.add_columns("time", "kind", "sym", "src", "summary")
        yield table
        yield Input(
            placeholder="filter by sym / kind / src / summary  (enter or esc)", id="search"
        )
        yield Static("", id="inspector", markup=True)
        yield Footer()

    async def on_mount(self) -> None:
        self.set_interval(2.0, self._poll)
        self.run_worker(self._consume(), exclusive=False)
        await self._load_recent()
        await self._poll()

    async def _poll(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_poll if self._last_poll else 2.0
        self._last_poll = now
        try:
            feeds_r = await self._client.get_feeds()
            sinks_r = await self._client.get_sinks()
            health_r = await self._client.get_health()
        except Exception as exc:
            self.query_one("#status", Static).update(f"[red]offline: {exc}[/red]")
            return
        feeds = feeds_r.get("data", []) if isinstance(feeds_r, dict) else (feeds_r or [])
        sinks = sinks_r.get("sinks", []) if isinstance(sinks_r, dict) else (sinks_r or [])
        self._health = health_r if isinstance(health_r, dict) else {}
        self._state.feeds = feeds
        self._state.sinks = sinks

        # compute per-feed rates from events_total deltas
        for f in feeds:
            name = f.get("name", "")
            total = int(f.get("events_total", 0))
            prev = self._prev_totals.get(name, total)
            self._feed_rates[name] = max(0.0, (total - prev) / elapsed)
            self._prev_totals[name] = total

        self.query_one("#status", Static).update(
            _status_text(self._state, self._health, self._paused)
        )
        self.query_one("#feeds", Static).update(_feeds_text(feeds, self._feed_rates))
        self.query_one("#sinks", Static).update(_sinks_text(sinks))

    def _passes_filter(self, evt: dict[str, Any]) -> bool:
        if self._filter_kind and evt.get("kind") != self._filter_kind:
            return False
        if self._filter_sym and str(evt.get("symbol", "")).upper() != self._filter_sym.upper():
            return False
        if self._search_text:
            q = self._search_text.lower()
            haystack = " ".join([
                str(evt.get("symbol", "")),
                str(evt.get("kind", "")),
                str(evt.get("source", "")),
                str(evt.get("summary", "")),
            ]).lower()
            if q not in haystack:
                return False
        return True

    def _apply_filter(self) -> None:
        table = self.query_one("#events", DataTable)
        table.clear()
        for key, evt in self._events.items():
            self._add_row(table, key, evt)

    async def _load_recent(self) -> None:
        try:
            recent = await self._client.get_recent()
        except Exception:
            return
        events = recent.get("events", []) if isinstance(recent, dict) else (recent or [])
        for evt in events:
            key = str(evt.get("seq", id(evt)))
            self._events[key] = evt
        self._apply_filter()

    def _add_row(self, table: DataTable[str], key: str, evt: dict[str, Any]) -> None:
        if not self._passes_filter(evt):
            return
        kind = str(evt.get("kind", ""))
        kc = KIND_COLOR.get(kind, "white")
        table.add_row(
            str(evt.get("ts", ""))[11:19],
            f"[{kc}]{kind}[/{kc}]",
            str(evt.get("symbol", "")),
            str(evt.get("source", "")),
            str(evt.get("summary", ""))[:60],
            key=key,
        )

    async def _consume(self) -> None:
        try:
            async for evt in self._client.stream_events():
                if self._paused:
                    continue
                self._state.on_event(evt, now=time.monotonic())
                if not self._passes_filter(evt):
                    continue
                table = self.query_one("#events", DataTable)
                key = str(evt.get("seq", id(evt)))
                self._events[key] = evt
                self._add_row(table, key, evt)
                if table.row_count > 500:
                    try:
                        oldest = next(iter(table.rows))
                        self._events.pop(str(oldest.value), None)
                        table.remove_row(oldest)
                    except StopIteration:
                        pass
        except Exception:
            pass

    def action_inspect_row(self) -> None:
        inspector = self.query_one("#inspector", Static)
        if "shown" in inspector.classes:
            inspector.remove_class("shown")
            return
        table = self.query_one("#events", DataTable)
        try:
            row_idx = table.cursor_coordinate.row
            row_key = table.ordered_rows[row_idx].key.value
            evt = self._events.get(str(row_key), {})
        except Exception:
            return
        payload_str = (
            json.dumps(evt.get("payload"), indent=2)[:400]
            if evt.get("payload") is not None
            else ""
        )
        inspector.update(
            f"[dim]kind[/dim] {evt.get('kind', '')}  "
            f"[dim]sym[/dim] {evt.get('symbol', '')}  "
            f"[dim]src[/dim] {evt.get('source', '')}  "
            f"[dim]at[/dim] {str(evt.get('ts', ''))[11:22]}\n"
            f"[dim]key[/dim] {evt.get('idempotency_key', '')}\n"
            f"{payload_str}"
        )
        inspector.add_class("shown")

    def action_open_search(self) -> None:
        search = self.query_one("#search", Input)
        search.add_class("shown")
        search.focus()

    def on_input_changed(self, event: Input.Changed) -> None:
        if event.input.id == "search":
            self._search_text = event.value.strip()
            self._apply_filter()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id == "search":
            self.query_one("#events", DataTable).focus()

    def action_close_overlay(self) -> None:
        search = self.query_one("#search", Input)
        if "shown" in search.classes:
            search.remove_class("shown")
            search.clear()
            self._search_text = ""
            self._apply_filter()
            self.query_one("#events", DataTable).focus()
            return
        self.query_one("#inspector", Static).remove_class("shown")

    def action_toggle_pause(self) -> None:
        self._paused = not self._paused
        self.sub_title = "PAUSED" if self._paused else ""

    def action_cursor_down(self) -> None:
        table = self.query_one("#events", DataTable)
        table.action_cursor_down()

    def action_cursor_up(self) -> None:
        table = self.query_one("#events", DataTable)
        table.action_cursor_up()

    def action_page_down(self) -> None:
        table = self.query_one("#events", DataTable)
        table.action_page_down()

    def action_page_up(self) -> None:
        table = self.query_one("#events", DataTable)
        table.action_page_up()

    def action_home(self) -> None:
        table = self.query_one("#events", DataTable)
        table.move_cursor(row=0)

def main() -> None:
    ap = argparse.ArgumentParser(description="Ingestion dashboard (TUI)")
    ap.add_argument("--url", default="http://localhost:8001")
    DashApp(ap.parse_args().url).run()


if __name__ == "__main__":
    main()
