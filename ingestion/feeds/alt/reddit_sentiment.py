"""Reddit sentiment connector — r/wallstreetbets, r/stocks mention counts.

Polls the Reddit JSON API (append .json to any subreddit listing) for
recent posts mentioning tracked tickers. Emits SENTIMENT events with
mention counts and basic sentiment (upvote ratio as proxy).

No API key required for read-only .json endpoints; rate limit ~60 req/min.

Register with type key: ``reddit_sentiment_rest``
"""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_SUBREDDIT_JSON = "https://www.reddit.com/r/{subreddit}/new.json?limit=100"

_DEFAULT_SUBREDDITS = ["wallstreetbets", "stocks", "investing", "options"]

_TICKER_RE = re.compile(r"\$([A-Z]{1,5})\b")
_NOISE = frozenset(
    {
        "CEO",
        "IPO",
        "ETF",
        "SEC",
        "FDA",
        "YOLO",
        "HODL",
        "DD",
        "WSB",
        "OTC",
        "ATH",
        "ATL",
        "EPS",
        "GDP",
        "FED",
        "IMO",
        "FOMO",
        "FYI",
        "RH",
        "SPAC",
        "NFT",
        "AI",
        "EV",
        "PE",
        "IV",
        "RSI",
        "MACD",
    }
)


class RedditSentimentRestFeed(RestConnector):
    """Polls Reddit for ticker mentions and sentiment signals.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` determines which
        tickers to track. ``config.poll_interval_s`` defaults to 900 s.
    subreddits:
        Subreddits to scan (default: wallstreetbets, stocks, investing, options).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        subreddits: list[str] | None = None,
    ) -> None:
        super().__init__(config)
        self._subreddits = subreddits or _DEFAULT_SUBREDDITS
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={
                "User-Agent": "ingestion-service/0.1 (reddit sentiment feed)",
                "Accept": "application/json",
            }
        )

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._session:
            return []

        symbol_set = (
            frozenset(s.upper() for s in self.config.symbols) if self.config.symbols else None
        )
        mentions: dict[str, _TickerStats] = {}

        for sub in self._subreddits:
            posts = await self._fetch_subreddit(sub)
            for post in posts:
                title = str(post.get("title", ""))
                selftext = str(post.get("selftext", ""))
                text = f"{title} {selftext}"
                upvote_ratio = float(post.get("upvote_ratio", 0.5))
                score = int(post.get("score", 0))
                num_comments = int(post.get("num_comments", 0))

                tickers = _extract_tickers(text)
                if symbol_set:
                    tickers = tickers & symbol_set
                for ticker in tickers:
                    stats = mentions.setdefault(ticker, _TickerStats())
                    stats.mention_count += 1
                    stats.total_upvote_ratio += upvote_ratio
                    stats.total_score += score
                    stats.total_comments += num_comments
                    stats.subreddits.add(sub)

        return [
            {
                "symbol": ticker,
                "mention_count": stats.mention_count,
                "avg_upvote_ratio": round(stats.total_upvote_ratio / stats.mention_count, 3),
                "total_score": stats.total_score,
                "total_comments": stats.total_comments,
                "subreddits": sorted(stats.subreddits),
            }
            for ticker, stats in sorted(
                mentions.items(), key=lambda x: x[1].mention_count, reverse=True
            )
        ]

    async def _fetch_subreddit(self, subreddit: str) -> list[dict[str, Any]]:
        if not self._session:
            return []
        url = _SUBREDDIT_JSON.format(subreddit=subreddit)
        try:
            async with self._session.get(
                url,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    logger.warning("Reddit r/%s returned HTTP %d", subreddit, resp.status)
                    return []
                data = await resp.json(content_type=None)
                children = data.get("data", {}).get("children", [])
                return [c.get("data", {}) for c in children]
        except Exception:
            logger.warning("Reddit fetch failed for r/%s", subreddit, exc_info=True)
            return []

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw["symbol"])
        now = datetime.now(UTC)

        payload = json.dumps(
            {
                "symbol": symbol,
                "mention_count": raw["mention_count"],
                "avg_upvote_ratio": raw["avg_upvote_ratio"],
                "total_score": raw["total_score"],
                "total_comments": raw["total_comments"],
                "subreddits": raw["subreddits"],
                "source": "reddit",
                "as_of": now.isoformat(),
            },
            default=str,
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="reddit",
            dataset="sentiment",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
        )
        return RawEvent(
            idempotency_key=key,
            source="reddit",
            dataset="sentiment",
            symbol=symbol,
            kind=EventKind.SENTIMENT,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
        )


class _TickerStats:
    __slots__ = (
        "mention_count",
        "subreddits",
        "total_comments",
        "total_score",
        "total_upvote_ratio",
    )

    def __init__(self) -> None:
        self.mention_count = 0
        self.total_upvote_ratio = 0.0
        self.total_score = 0
        self.total_comments = 0
        self.subreddits: set[str] = set()


def _extract_tickers(text: str) -> set[str]:
    matches = _TICKER_RE.findall(text)
    return {m for m in matches if m not in _NOISE and len(m) >= 2}
