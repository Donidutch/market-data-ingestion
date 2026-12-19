from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ingestion.connectors.base import BaseConnector

logger = logging.getLogger(__name__)

# Type alias for feed class: callable accepting ConnectorConfig → BaseConnector
type FeedFactory = type[BaseConnector]


class FeedRegistry:
    """Maps feed type strings to connector classes.

    Usage:
        registry = FeedRegistry()
        registry.register("alpaca_bars_ws", AlpacaBarsWsFeed)
        cls = registry.get("alpaca_bars_ws")
        connector = cls(config)

    Raises:
        KeyError: If the requested feed type is not registered.
    """

    def __init__(self) -> None:
        self._registry: dict[str, FeedFactory] = {}

    def register(self, feed_type: str, cls: FeedFactory) -> None:
        """Register a feed type string to a connector class.

        Parameters
        ----------
        feed_type:
            The string key used in config (e.g. ``"alpaca_bars_ws"``).
        cls:
            The connector class to instantiate for this type.
        """
        if feed_type in self._registry:
            logger.warning("Overwriting existing feed registration for %r", feed_type)
        self._registry[feed_type] = cls
        logger.debug("Registered feed type %r → %s", feed_type, cls.__name__)

    def get(self, feed_type: str) -> FeedFactory:
        """Return the connector class for *feed_type*.

        Parameters
        ----------
        feed_type:
            The string key to look up.

        Returns
        -------
        FeedFactory
            The connector class registered under *feed_type*.

        Raises:
        ------
        KeyError
            If *feed_type* has not been registered.
        """
        if feed_type not in self._registry:
            available = ", ".join(sorted(self._registry))
            raise KeyError(f"Unknown feed type {feed_type!r}. Available: {available or '(none)'}")
        return self._registry[feed_type]

    def registered_types(self) -> list[str]:
        """Return all registered feed type strings."""
        return sorted(self._registry)

    def __contains__(self, feed_type: str) -> bool:
        return feed_type in self._registry


# Module-level default registry — wire at composition root
_default_registry: FeedRegistry | None = None


def get_default_registry() -> FeedRegistry:
    """Return (or lazily create) the module-level default registry."""
    global _default_registry
    if _default_registry is None:
        _default_registry = FeedRegistry()
        _register_builtins(_default_registry)
    return _default_registry


def _register_builtins(registry: FeedRegistry) -> None:
    """Register all built-in feed types."""
    from ingestion.connectors.file import FileConnector
    from ingestion.connectors.rest import GenericRestConnector
    from ingestion.feeds.alpaca.bars import AlpacaBarsWsFeed
    from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed
    from ingestion.feeds.alpaca.news import AlpacaNewsWsFeed
    from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed
    from ingestion.feeds.alt.app_rankings import AppRankingsRestFeed
    from ingestion.feeds.alt.congress_trades import CongressTradesRestFeed
    from ingestion.feeds.alt.earnings import EarningsRestFeed
    from ingestion.feeds.alt.fin_news import FinNewsRestFeed
    from ingestion.feeds.alt.finnhub_news import FinnhubNewsRestFeed
    from ingestion.feeds.alt.fred import FredRestFeed
    from ingestion.feeds.alt.google_trends import (
        GoogleTrendsRestFeed,
        GoogleTrendsStrategyRestFeed,
    )
    from ingestion.feeds.alt.job_postings import JobPostingsRestFeed
    from ingestion.feeds.alt.patents import PatentsRestFeed
    from ingestion.feeds.alt.reddit_sentiment import RedditSentimentRestFeed
    from ingestion.feeds.alt.rss import RssRestFeed
    from ingestion.feeds.alt.sec_edgar import SecEdgarRestFeed
    from ingestion.feeds.alt.shipping import ShippingRestFeed
    from ingestion.feeds.alt.stocktwits import StockTwitsRestFeed
    from ingestion.feeds.alt.transcripts import TranscriptRestFeed
    from ingestion.feeds.alt.unusual_whales import UnusualWhalesRestFeed
    from ingestion.feeds.alt.yahoo_filings import YahooFilingsRestFeed
    from ingestion.feeds.alt.yahoo_screener import YahooScreenerRestFeed
    from ingestion.feeds.yahoo.earnings_history import YahooEarningsHistoryRestFeed
    from ingestion.feeds.yahoo.fundamentals import YahooFundamentalsRestFeed
    from ingestion.feeds.yahoo.historical_bars import YahooHistoricalBarsFeed
    from ingestion.feeds.yahoo.news import YahooNewsRestFeed
    from ingestion.feeds.yahoo.quotes_rest import YahooQuotesRestFeed
    from ingestion.feeds.yahoo.quotes_ws import YahooQuotesWsFeed

    registry.register("csv_local", FileConnector)
    registry.register("jsonl_local", FileConnector)
    registry.register("alpaca_bars_ws", AlpacaBarsWsFeed)
    registry.register("alpaca_bars_historical", AlpacaHistoricalBarsFeed)
    registry.register("alpaca_news_ws", AlpacaNewsWsFeed)
    registry.register("alpaca_quotes_ws", AlpacaQuotesWsFeed)
    registry.register("yahoo_news_rest", YahooNewsRestFeed)
    registry.register("yahoo_bars_historical", YahooHistoricalBarsFeed)
    registry.register("yahoo_quotes_rest", YahooQuotesRestFeed)
    registry.register("yahoo_quotes_ws", YahooQuotesWsFeed)
    registry.register("yahoo_fundamentals_rest", YahooFundamentalsRestFeed)
    registry.register("yahoo_earnings_history_rest", YahooEarningsHistoryRestFeed)
    registry.register("earnings_rest", EarningsRestFeed)
    registry.register("transcript_rest", TranscriptRestFeed)
    registry.register("finnews_rest", FinNewsRestFeed)
    registry.register("fred_rest", FredRestFeed)
    registry.register("rss_rest", RssRestFeed)
    registry.register("unusual_whales_rest", UnusualWhalesRestFeed)
    registry.register("yahoo_screener_rest", YahooScreenerRestFeed)
    registry.register("google_trends_rest", GoogleTrendsRestFeed)
    registry.register("google_trends_discovery_rest", GoogleTrendsStrategyRestFeed)
    registry.register("sec_edgar_rest", SecEdgarRestFeed)
    registry.register("yahoo_filings_rest", YahooFilingsRestFeed)
    registry.register("finnhub_news_rest", FinnhubNewsRestFeed)
    registry.register("reddit_sentiment_rest", RedditSentimentRestFeed)
    registry.register("stocktwits_rest", StockTwitsRestFeed)
    registry.register("congress_trades_rest", CongressTradesRestFeed)
    registry.register("patents_rest", PatentsRestFeed)
    registry.register("job_postings_rest", JobPostingsRestFeed)
    registry.register("app_rankings_rest", AppRankingsRestFeed)
    registry.register("shipping_rest", ShippingRestFeed)
    registry.register("rest", GenericRestConnector)
