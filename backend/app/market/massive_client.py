"""Massive (Polygon.io) API client for real market data."""

from __future__ import annotations

import asyncio
import logging
import time

from massive import RESTClient
from massive.rest.models import SnapshotMarketType

from .cache import PriceCache
from .interface import MarketDataSource

logger = logging.getLogger(__name__)


def _number(value: object) -> float | None:
    """Return value as a float, or None if it isn't a usable number."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def extract_price(snapshot: object) -> float | None:
    """Best available price for a snapshot, most-live first.

    last_trade is absent on Basic and Starter plans, which do not include
    trade-level data, so fall back through the bar closes. Returns None if the
    snapshot carries no usable price at all.
    """
    last_trade = getattr(snapshot, "last_trade", None)
    price = _number(getattr(last_trade, "price", None))
    if price is not None:
        return price

    for attr in ("min", "day", "prev_day"):
        bar = getattr(snapshot, attr, None)
        close = _number(getattr(bar, "close", None))
        if close is not None:
            return close

    return None


def extract_timestamp(snapshot: object) -> float:
    """Timestamp for a snapshot as Unix seconds.

    Massive mixes units: LastTrade.sip_timestamp is nanoseconds while bar
    timestamps are milliseconds. Normalise here so nothing downstream has to.
    """
    last_trade = getattr(snapshot, "last_trade", None)
    sip = _number(getattr(last_trade, "sip_timestamp", None))
    if sip is not None:
        return sip / 1_000_000_000

    minute = getattr(snapshot, "min", None)
    minute_ts = _number(getattr(minute, "timestamp", None))
    if minute_ts is not None:
        return minute_ts / 1_000

    return time.time()


class MassiveDataSource(MarketDataSource):
    """MarketDataSource backed by the Massive (Polygon.io) REST API.

    Polls GET /v2/snapshot/locale/us/markets/stocks/tickers for all watched
    tickers in a single API call, then writes results to the PriceCache.

    Rate limits:
      - Free tier: 5 req/min → poll every 15s (default)
      - Paid tiers: higher limits → poll every 2-5s
    """

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        poll_interval: float = 15.0,
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._interval = poll_interval
        self._tickers: list[str] = []
        self._task: asyncio.Task | None = None
        self._client: RESTClient | None = None

    async def start(self, tickers: list[str]) -> None:
        self._client = RESTClient(api_key=self._api_key)
        self._tickers = list(tickers)

        # Do an immediate first poll so the cache has data right away
        await self._poll_once()

        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info(
            "Massive poller started: %d tickers, %.1fs interval",
            len(tickers),
            self._interval,
        )

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._client = None
        logger.info("Massive poller stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        if ticker not in self._tickers:
            self._tickers.append(ticker)
            logger.info("Massive: added ticker %s (will appear on next poll)", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        self._tickers = [t for t in self._tickers if t != ticker]
        self._cache.remove(ticker)
        logger.info("Massive: removed ticker %s", ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- Internal ---

    async def _poll_loop(self) -> None:
        """Poll on interval. First poll already happened in start()."""
        while True:
            await asyncio.sleep(self._interval)
            await self._poll_once()

    async def _poll_once(self) -> None:
        """Execute one poll cycle: fetch snapshots, update cache."""
        if not self._tickers or not self._client:
            return

        try:
            # The Massive RESTClient is synchronous — run in a thread to
            # avoid blocking the event loop.
            snapshots = await asyncio.to_thread(self._fetch_snapshots)
            processed = 0
            for snap in snapshots:
                ticker = getattr(snap, "ticker", None)
                price = extract_price(snap)
                if not ticker or price is None:
                    logger.warning("Skipping snapshot with no usable price: %s", ticker or "???")
                    continue
                self._cache.update(
                    ticker=ticker,
                    price=price,
                    timestamp=extract_timestamp(snap),
                )
                processed += 1
            logger.debug("Massive poll: updated %d/%d tickers", processed, len(self._tickers))

        except Exception as e:
            logger.error("Massive poll failed: %s", e)
            # Don't re-raise — the loop will retry on the next interval.
            # Common failures: 401 (bad key), 429 (rate limit), network errors.

    def _fetch_snapshots(self) -> list:
        """Synchronous call to the Massive REST API. Runs in a thread."""
        return self._client.get_snapshot_all(
            market_type=SnapshotMarketType.STOCKS,
            tickers=self._tickers,
        )
