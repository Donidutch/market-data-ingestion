"""SEC EDGAR connector — 13F holdings, 8-K events, insider transactions.

Polls the SEC EDGAR submissions API for recent filings and emits
FILING events. Free API, no key needed — only a User-Agent with contact
email is required (SEC fair-access policy: 10 req/s max).

Register with type key: ``sec_edgar_rest``
"""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
_COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"

_FILING_TYPES = frozenset({"13-F", "13F-HR", "8-K", "4", "3", "5"})

# SEC asks for a contact address in the User-Agent; set SEC_USER_AGENT to your own.
_SEC_USER_AGENT = os.environ.get(
    "SEC_USER_AGENT", "market-data-ingestion/0.1 (contact@example.com)"
)


class SecEdgarRestFeed(RestConnector):
    """Polls SEC EDGAR for recent filings and emits FILING events.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` filters by ticker.
        ``config.poll_interval_s`` defaults to 600 s (10 min).
    filing_types:
        Filing form types to fetch (default: 13F-HR, 8-K, 4).
    contact_email:
        Contact email for SEC User-Agent header (required by SEC policy).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        filing_types: list[str] | None = None,
        contact_email: str = "",
    ) -> None:
        super().__init__(config)
        self._filing_types = frozenset(filing_types) if filing_types else _FILING_TYPES
        self._contact_email = contact_email
        self._session: aiohttp.ClientSession | None = None
        self._ticker_to_cik: dict[str, str] = {}

    async def on_connect(self) -> None:
        ua = (
            f"ingestion-service/0.1 ({self._contact_email})"
            if self._contact_email
            else _SEC_USER_AGENT
        )
        self._session = aiohttp.ClientSession(
            headers={
                "User-Agent": ua,
                "Accept": "application/json",
            }
        )
        await self._load_ticker_map()

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _load_ticker_map(self) -> None:
        if not self._session:
            return
        try:
            async with self._session.get(
                _COMPANY_TICKERS_URL,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                if resp.status != 200:
                    logger.warning("SEC company_tickers returned HTTP %d", resp.status)
                    return
                data = await resp.json(content_type=None)
                for entry in data.values():
                    ticker = str(entry.get("ticker", "")).upper()
                    cik = str(entry.get("cik_str", ""))
                    if ticker and cik:
                        self._ticker_to_cik[ticker] = cik.zfill(10)
        except Exception:
            logger.warning("Failed to load SEC ticker-CIK map", exc_info=True)

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._session:
            return []

        symbols = self.config.symbols or list(self._ticker_to_cik.keys())[:50]
        ciks = [self._ticker_to_cik[s] for s in symbols if s in self._ticker_to_cik]

        if not ciks:
            logger.debug("SecEdgarRestFeed: no CIKs resolved for symbols")
            return []

        results: list[dict[str, Any]] = []
        for cik in ciks[:20]:
            filings = await self._fetch_filings_for_cik(cik)
            results.extend(filings)

        return results

    async def _fetch_filings_for_cik(self, cik: str) -> list[dict[str, Any]]:
        if not self._session:
            return []
        url = _SUBMISSIONS_URL.format(cik=cik)
        try:
            async with self._session.get(
                url,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    return []
                data = await resp.json(content_type=None)
        except Exception:
            logger.warning("SEC EDGAR fetch failed for CIK %s", cik, exc_info=True)
            return []

        tickers = data.get("tickers", [])
        ticker = str(tickers[0]).upper() if tickers else ""
        company = str(data.get("name", ""))
        recent = data.get("filings", {}).get("recent", {})
        if not recent:
            return []

        forms = recent.get("form", [])
        dates = recent.get("filingDate", [])
        accessions = recent.get("accessionNumber", [])
        descriptions = recent.get("primaryDocDescription", [])

        results: list[dict[str, Any]] = []
        for i, form in enumerate(forms[:50]):
            if form not in self._filing_types:
                continue
            results.append(
                {
                    "symbol": ticker or cik,
                    "company": company,
                    "cik": cik,
                    "form_type": form,
                    "filing_date": dates[i] if i < len(dates) else "",
                    "accession_number": accessions[i] if i < len(accessions) else "",
                    "description": descriptions[i] if i < len(descriptions) else "",
                }
            )

        return results[:10]

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        filing_date = raw.get("filing_date", "")
        now = datetime.now(UTC)

        try:
            occurred_at = (
                datetime.fromisoformat(filing_date).replace(tzinfo=UTC) if filing_date else now
            )
        except ValueError:
            occurred_at = now

        payload = json.dumps(raw, default=str).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="sec_edgar",
            dataset="filings",
            symbol=symbol,
            occurred_at=occurred_at,
            payload_sha256=sha,
            vendor_event_id=raw.get("accession_number"),
        )
        return RawEvent(
            idempotency_key=key,
            source="sec_edgar",
            dataset="filings",
            symbol=symbol,
            kind=EventKind.FILING,
            occurred_at=occurred_at,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=raw.get("accession_number"),
        )
