"""Google Trends REST connectors — interest over time + discovery.

Two feed types:
  google_trends_rest          — fetches SVI for explicit (symbol, query) pairs
  google_trends_discovery_rest — discovers trending tickers via related queries

Both emit RAW events stored in DuckDB.  HttpNotifySink skips RAW kind.

pytrends blocks, so all API calls run in asyncio.to_thread.
Rate-limit errors are retried with exponential backoff (same strategy as
the TradingLib GoogleTrendsFeed).
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# pytrends helpers (ported from trading/data/providers/trends/)
# ---------------------------------------------------------------------------

_STOCK_SUFFIXES = (
    " stock price",
    " stock today",
    " stock news",
    " stock forecast",
    " stocks to buy",
    " stocks today",
    " stocks news",
    " stocks reddit",
    " stock market",
    " stock market",
    " stock",
    " stocks",
    " shares",
    " share price",
    " ipo",
    " etf",
    " calls",
    " puts",
)

_NOISE_PATTERNS = (
    ".",
    "gta",
    "how to",
    "what ",
    "why ",
    "when ",
    "is the",
    "is stock",
    "market",
    "today",
    "stocks",
    "stock",
    "price",
    "share",
    "nyse",
    "nasdaq",
    "what is",
    "to buy",
    "buy",
    "best",
    "common",
    "how",
    "dividend",
    "exchange",
    "penny",
    "trading",
    "top",
    "s&p 500",
    "index",
)

_US_EXCHANGES = frozenset({"NMS", "NYQ", "NGM", "PCX", "ASE", "BTS", "NAS", "NYSE", "NASDAQ"})


def _strip_suffix(term: str) -> str:
    lower = term.lower()
    for suffix in _STOCK_SUFFIXES:
        if lower.endswith(suffix):
            return term[: len(term) - len(suffix)].strip()
    return term


def _is_noise(term: str) -> bool:
    lower = term.lower()
    return any(p in lower for p in _NOISE_PATTERNS)


def _normalise_proxy(raw: str) -> str:
    """Normalise a proxy string to ``http://user:pass@host:port`` URL form.

    Accepts both URL form (already correct) and the common provider format
    ``host:port:user:pass`` (e.g. from Webshare / BrightData credential exports).
    """
    raw = raw.strip()
    if raw.startswith(("http://", "https://", "socks5://")):
        return raw
    parts = raw.split(":")
    if len(parts) == 4:
        host, port, user, password = parts
        return f"http://{user}:{password}@{host}:{port}"
    if len(parts) == 2:
        return f"http://{raw}"
    logger.warning("google_trends: unrecognised proxy format %r — using as-is", raw)
    return raw


def _parse_proxies(proxies: list[str] | str | None) -> list[str]:
    """Split a comma-separated proxy string (or list) and normalise each entry."""
    if proxies is None:
        return []
    if isinstance(proxies, str):
        raw_list = [p.strip() for p in proxies.split(",") if p.strip()]
    else:
        raw_list = [p.strip() for p in proxies if p.strip()]
    normalised = [_normalise_proxy(p) for p in raw_list]
    if normalised:
        logger.info(
            "google_trends: using %d proxy/proxies: %s",
            len(normalised),
            ", ".join(p.split("@")[-1] for p in normalised),  # host:port only, no creds in logs
        )
    return normalised


def _infer_granularity(timeframe: str) -> str:
    tf = timeframe.lower()
    if tf.startswith("now"):
        return "hourly"
    if any(x in tf for x in ("5-y", "3-y", "12-m", "1-y")):
        return "weekly"
    return "daily"


def _to_utc(ts: Any) -> datetime:
    if hasattr(ts, "to_pydatetime"):
        dt: datetime = ts.to_pydatetime()
    elif isinstance(ts, datetime):
        dt = ts
    else:
        dt = datetime.fromisoformat(str(ts))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _svi_velocity(series: Any, window: int = 3) -> float:
    clean = series.dropna()
    if len(clean) < window + 1:
        return 0.0
    return float(clean.diff().tail(window).mean())


def _new_client(*, hl: str, tz: int, timeout: tuple[int, int], proxies: list[str]) -> Any:
    from pytrends.request import TrendReq

    kwargs: dict[str, Any] = {"hl": hl, "tz": tz, "timeout": timeout}
    if proxies:
        kwargs["proxies"] = proxies
    return TrendReq(**kwargs)


def _fetch_interest_sync(
    keywords: list[str],
    *,
    timeframe: str,
    geo: str,
    hl: str,
    tz: int,
    timeout: tuple[int, int],
    proxies: list[str],
    max_attempts: int,
) -> Any:
    """Blocking: fetch interest_over_time for up to 5 keywords per batch."""
    import pandas as pd

    client = _new_client(hl=hl, tz=tz, timeout=timeout, proxies=proxies)
    frames = []
    for i in range(0, len(keywords), 5):
        batch = keywords[i : i + 5]
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                client.build_payload(kw_list=batch, cat=0, timeframe=timeframe, geo=geo, gprop="")
                frames.append(client.interest_over_time())
                break
            except Exception as exc:
                last_exc = exc
                client = _new_client(hl=hl, tz=tz, timeout=timeout, proxies=proxies)
                sleep = min(60, 2 ** (attempt - 1)) + random.uniform(0.5, 3.0)
                logger.warning(
                    "google_trends: interest attempt %d/%d err=%r sleep=%.1fs",
                    attempt,
                    max_attempts,
                    exc,
                    sleep,
                )
                time.sleep(sleep)
        else:
            raise RuntimeError(
                f"fetch_interest failed after {max_attempts} attempts: {last_exc!r}"
            )

    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, axis=1)
    if "isPartial" in df.columns:
        df = df.drop(columns=["isPartial"])
    return df


def _related_queries_sync(
    seeds: list[str],
    *,
    timeframe: str,
    geo: str,
    hl: str,
    tz: int,
    timeout: tuple[int, int],
    proxies: list[str],
    max_attempts: int,
) -> dict[str, dict[str, Any]]:
    """Blocking: fetch related queries for seed keywords."""
    client = _new_client(hl=hl, tz=tz, timeout=timeout, proxies=proxies)
    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            client.build_payload(seeds, cat=0, timeframe=timeframe, geo=geo, gprop="")
            related: dict[str, dict[str, Any]] = client.related_queries()
            return related
        except Exception as exc:
            last_exc = exc
            client = _new_client(hl=hl, tz=tz, timeout=timeout, proxies=proxies)
            sleep = min(60, 2 ** (attempt - 1)) + random.uniform(0.5, 3.0)
            logger.warning(
                "google_trends: related attempt %d/%d err=%r sleep=%.1fs",
                attempt,
                max_attempts,
                exc,
                sleep,
            )
            time.sleep(sleep)
    raise RuntimeError(f"related_queries failed after {max_attempts} attempts: {last_exc!r}")


def _resolve_ticker(term: str) -> str | None:
    import yfinance as yf

    try:
        lookup = yf.Lookup(term).get_stock(count=1)
        if not lookup.empty:
            return str(lookup.index[0])
    except Exception:
        pass
    try:
        results = yf.Search(term, max_results=3)
        for q in getattr(results, "quotes", []):
            sym = q.get("symbol", "")
            if "." not in sym and q.get("quoteType", "").upper() == "EQUITY":
                exchange = q.get("exchange", "") or q.get("fullExchangeName", "")
                if exchange in _US_EXCHANGES:
                    return str(sym)
    except Exception:
        pass
    return None


def _process_related(
    related_raw: dict[str, dict[str, Any]],
    seeds: list[str],
) -> list[str]:
    """Resolve rising related queries to ticker symbols."""
    import pandas as pd

    frames = []
    for seed in seeds:
        result = related_raw.get(seed, {})
        rising = result.get("rising")
        if rising is not None and not rising.empty:
            frames.append(rising)

    if not frames:
        return []

    df = pd.concat(frames, ignore_index=True)
    df = df[~df["query"].apply(lambda q: _is_noise(_strip_suffix(q)))]
    df["query"] = df["query"].apply(_strip_suffix)
    df = df.drop_duplicates("query").sort_values("value", ascending=False)

    tickers: list[str] = []
    seen: set[str] = set()
    for term in df["query"].tolist():
        ticker = _resolve_ticker(term)
        if ticker and ticker not in seen:
            seen.add(ticker)
            tickers.append(ticker)
    return tickers


# ---------------------------------------------------------------------------
# Shared event builder
# ---------------------------------------------------------------------------


def _make_raw_event(
    symbol: str,
    query: str,
    svi: float,
    granularity: str,
    as_of: datetime,
    source: str,
) -> RawEvent:
    now = datetime.now(UTC)
    payload = json.dumps(
        {
            "symbol": symbol,
            "query": query,
            "svi": svi,
            "granularity": granularity,
            "as_of": as_of.isoformat(),
            "source": source,
        }
    ).encode()
    sha = sha256_bytes(payload)
    key = compute_key(
        source="google_trends",
        dataset="svi",
        symbol=symbol,
        occurred_at=as_of,
        payload_sha256=sha,
        discriminators={"query": query, "granularity": granularity},
    )
    return RawEvent(
        idempotency_key=key,
        source="google_trends",
        dataset="svi",
        symbol=symbol,
        kind=EventKind.RAW,
        occurred_at=as_of,
        received_at=now,
        payload=payload,
        payload_sha256=sha,
    )


# ---------------------------------------------------------------------------
# Connector: direct interest fetch
# ---------------------------------------------------------------------------


class GoogleTrendsRestFeed(RestConnector):
    """Fetches Google Trends SVI for explicit (symbol, query) pairs.

    Mirrors ``GoogleTrendsFeed`` from ``trading/data/providers/trends/``.

    Parameters
    ----------
    config:
        Standard connector config.  ``config.poll_interval_s`` defaults to
        21 600 s (6 h) — Google Trends updates roughly every 6-12 h.
    keywords:
        List of ``{symbol, query}`` dicts, e.g.::

            keywords:
              - {symbol: AAPL, query: "Apple stock"}
              - {symbol: NVDA, query: "NVIDIA stock"}
    timeframe:
        pytrends timeframe string, e.g. ``"today 1-m"``, ``"now 7-d"``.
    geo:
        Country code, e.g. ``"US"``.
    hl:
        Language for Google Trends UI, e.g. ``"en-US"``.
    tz:
        Timezone offset in minutes (360 = UTC-6 / CST).
    proxies:
        Optional HTTP proxy URLs (comma-separated string or list).
    max_attempts:
        Retry limit per API call before raising.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        keywords: list[dict[str, str]] | None = None,
        timeframe: str = "today 1-m",
        geo: str = "US",
        hl: str = "en-US",
        tz: int = 360,
        proxies: list[str] | str | None = None,
        max_attempts: int = 20,
    ) -> None:
        super().__init__(config)
        self._keyword_pairs: list[tuple[str, str]] = [
            (kw["symbol"], kw["query"]) for kw in (keywords or [])
        ]
        self._timeframe = timeframe
        self._geo = geo
        self._hl = hl
        self._tz = tz
        self._proxies: list[str] = _parse_proxies(proxies)
        self._max_attempts = max_attempts

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._keyword_pairs:
            logger.warning("GoogleTrendsRestFeed: no keywords configured — skipping")
            return []

        queries = [q for _, q in self._keyword_pairs]
        symbol_for = {q: s for s, q in self._keyword_pairs}
        granularity = _infer_granularity(self._timeframe)

        try:
            df = await asyncio.to_thread(
                _fetch_interest_sync,
                queries,
                timeframe=self._timeframe,
                geo=self._geo,
                hl=self._hl,
                tz=self._tz,
                timeout=(10, 30),
                proxies=self._proxies,
                max_attempts=self._max_attempts,
            )
        except Exception:
            logger.warning("GoogleTrendsRestFeed: fetch failed", exc_info=True)
            return []

        results = []
        for query in queries:
            if query not in df.columns:
                continue
            series = df[query].dropna()
            if series.empty:
                continue
            results.append(
                {
                    "symbol": symbol_for[query],
                    "query": query,
                    "svi": float(series.iloc[-1]),
                    "granularity": granularity,
                    "as_of": _to_utc(series.index[-1]),
                }
            )
        return results

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        return _make_raw_event(
            symbol=raw["symbol"],
            query=raw["query"],
            svi=raw["svi"],
            granularity=raw["granularity"],
            as_of=raw["as_of"],
            source="interest_over_time",
        )


# ---------------------------------------------------------------------------
# Connector: discovery via related queries
# ---------------------------------------------------------------------------

_DEFAULT_UNIVERSE: list[str] = [
    "AAPL",
    "MSFT",
    "NVDA",
    "GOOGL",
    "META",
    "AMZN",
    "TSLA",
    "AMD",
    "INTC",
    "AVGO",
    "ARM",
    "PLTR",
    "HOOD",
    "GME",
]


class GoogleTrendsStrategyRestFeed(RestConnector):
    """Discovers trending tickers via Google Trends related queries + SVI ranking.

    Mirrors ``TrendingTickersFeed`` from ``trading/data/providers/trends/``.

    Parameters
    ----------
    config:
        Standard connector config.  ``config.poll_interval_s`` defaults to
        21 600 s (6 h).
    seed_queries:
        Seed keywords to pull related queries from.
    related_timeframe:
        Timeframe for related-query discovery, e.g. ``"now 7-d"``.
    trends_timeframe:
        Timeframe for SVI interest fetch, e.g. ``"now 7-d"``.
    geo:
        Country code, e.g. ``"US"``.
    top_n:
        Maximum tickers to emit per cycle.
    min_velocity:
        Minimum mean SVI change over the last 3 periods to include a ticker.
    universe:
        Fallback ticker list if related-query discovery yields nothing.
    hl, tz, proxies, max_attempts:
        Same as ``GoogleTrendsRestFeed``.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        seed_queries: list[str] | None = None,
        related_timeframe: str = "now 7-d",
        trends_timeframe: str = "now 7-d",
        geo: str = "US",
        top_n: int = 10,
        min_velocity: float = 0.5,
        universe: list[str] | None = None,
        hl: str = "en-US",
        tz: int = 360,
        proxies: list[str] | str | None = None,
        max_attempts: int = 20,
    ) -> None:
        super().__init__(config)
        self._seeds = seed_queries or ["stocks", "stock"]
        self._related_timeframe = related_timeframe
        self._trends_timeframe = trends_timeframe
        self._geo = geo
        self._top_n = top_n
        self._min_velocity = min_velocity
        self._universe = universe if universe is not None else _DEFAULT_UNIVERSE
        self._hl = hl
        self._tz = tz
        self._proxies: list[str] = _parse_proxies(proxies)
        self._max_attempts = max_attempts

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def fetch_page(self) -> list[dict[str, Any]]:
        _kw = dict(
            geo=self._geo,
            hl=self._hl,
            tz=self._tz,
            timeout=(10, 30),
            proxies=self._proxies,
            max_attempts=self._max_attempts,
        )

        # 1. Related queries → candidate tickers
        try:
            related_raw = await asyncio.to_thread(
                _related_queries_sync,
                self._seeds,
                timeframe=self._related_timeframe,
                **_kw,  # type: ignore[arg-type]
            )
            tickers = await asyncio.to_thread(_process_related, related_raw, self._seeds)
        except Exception:
            logger.warning("GoogleTrendsStrategyRestFeed: related_queries failed", exc_info=True)
            tickers = []

        source = "related_queries"
        if not tickers:
            if not self._universe:
                logger.warning("GoogleTrendsStrategyRestFeed: no tickers and no universe")
                return []
            logger.info("GoogleTrendsStrategyRestFeed: falling back to universe")
            tickers = self._universe
            source = "universe_fallback"

        # 2. Interest over time for candidates
        try:
            df = await asyncio.to_thread(
                _fetch_interest_sync,
                tickers,
                timeframe=self._trends_timeframe,
                **_kw,  # type: ignore[arg-type]
            )
        except Exception:
            logger.warning("GoogleTrendsStrategyRestFeed: interest fetch failed", exc_info=True)
            return []

        granularity = _infer_granularity(self._trends_timeframe)

        # 3. Rank by velocity, emit top_n
        scored = [
            (_svi_velocity(df[t]), t)
            for t in tickers
            if t in df.columns and _svi_velocity(df[t]) >= self._min_velocity
        ]
        scored.sort(reverse=True)
        top = [t for _, t in scored[: self._top_n]]

        results = []
        for ticker in top:
            series = df[ticker].dropna()
            if series.empty:
                continue
            results.append(
                {
                    "symbol": ticker,
                    "query": ticker,
                    "svi": float(series.iloc[-1]),
                    "granularity": granularity,
                    "as_of": _to_utc(series.index[-1]),
                    "source": source,
                }
            )
        return results

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        return _make_raw_event(
            symbol=raw["symbol"],
            query=raw["query"],
            svi=raw["svi"],
            granularity=raw["granularity"],
            as_of=raw["as_of"],
            source=raw.get("source", "related_queries"),
        )
