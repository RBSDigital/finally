"""Tests for MassiveDataSource (mocked)."""

import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.market.cache import PriceCache
from app.market.massive_client import MassiveDataSource, extract_price, extract_timestamp


def _bar(close: float | None) -> SimpleNamespace:
    return SimpleNamespace(open=None, high=None, low=None, close=close, timestamp=None)


def _make_snapshot(
    ticker: str,
    price: float | None = None,
    sip_timestamp_ns: int | None = None,
    minute_close: float | None = None,
    minute_timestamp_ms: int | None = None,
    day_close: float | None = None,
    prev_day_close: float | None = None,
) -> SimpleNamespace:
    """Build a fake Massive TickerSnapshot with only the fields we read.

    SimpleNamespace rather than MagicMock: auto-created mock attributes would
    make every fallback branch look populated.
    """
    last_trade = None
    if price is not None:
        last_trade = SimpleNamespace(price=price, sip_timestamp=sip_timestamp_ns)

    minute = _bar(minute_close)
    minute.timestamp = minute_timestamp_ms

    return SimpleNamespace(
        ticker=ticker,
        last_trade=last_trade,
        min=minute,
        day=_bar(day_close),
        prev_day=_bar(prev_day_close),
    )


class TestPriceExtraction:
    """Price and timestamp resolution across plan tiers."""

    def test_prefers_last_trade(self):
        snap = _make_snapshot(
            "AAPL", price=190.50, minute_close=190.10, day_close=189.0, prev_day_close=188.0
        )
        assert extract_price(snap) == 190.50

    def test_falls_back_to_minute_close(self):
        """Starter and below have no trade-level data."""
        snap = _make_snapshot("AAPL", minute_close=190.10, day_close=189.0, prev_day_close=188.0)
        assert extract_price(snap) == 190.10

    def test_falls_back_to_day_close(self):
        snap = _make_snapshot("AAPL", day_close=189.0, prev_day_close=188.0)
        assert extract_price(snap) == 189.0

    def test_falls_back_to_prev_day_close(self):
        """Basic tier is end-of-day only."""
        snap = _make_snapshot("AAPL", prev_day_close=188.0)
        assert extract_price(snap) == 188.0

    def test_returns_none_when_nothing_available(self):
        assert extract_price(_make_snapshot("AAPL")) is None

    def test_timestamp_from_sip_nanoseconds(self):
        snap = _make_snapshot("AAPL", price=190.50, sip_timestamp_ns=1707580800000000000)
        assert extract_timestamp(snap) == 1707580800.0

    def test_timestamp_from_minute_milliseconds(self):
        snap = _make_snapshot("AAPL", minute_close=190.10, minute_timestamp_ms=1707580800000)
        assert extract_timestamp(snap) == 1707580800.0

    def test_timestamp_defaults_to_now(self):
        snap = _make_snapshot("AAPL", prev_day_close=188.0)
        assert extract_timestamp(snap) == pytest.approx(time.time(), abs=5)


@pytest.mark.asyncio
class TestMassiveDataSource:
    """Unit tests for MassiveDataSource with mocked API."""

    async def test_poll_updates_cache(self):
        """Test that polling updates the cache."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,  # Long interval so the loop doesn't auto-poll
        )
        source._tickers = ["AAPL", "GOOGL"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        mock_snapshots = [
            _make_snapshot("AAPL", 190.50, 1707580800000000000),
            _make_snapshot("GOOGL", 175.25, 1707580800000000000),
        ]

        with patch.object(source, "_fetch_snapshots", return_value=mock_snapshots):
            await source._poll_once()

        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("GOOGL") == 175.25

    async def test_malformed_snapshot_skipped(self):
        """Test that malformed snapshots are skipped gracefully."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,
        )
        source._tickers = ["AAPL", "BAD"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        good_snap = _make_snapshot("AAPL", 190.50, 1707580800000000000)
        bad_snap = _make_snapshot("BAD")  # No trade and no bar closes at all

        with patch.object(source, "_fetch_snapshots", return_value=[good_snap, bad_snap]):
            await source._poll_once()

        # Good ticker processed, bad one skipped
        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("BAD") is None

    async def test_api_error_does_not_crash(self):
        """Test that API errors don't crash the poller."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,
        )
        source._tickers = ["AAPL"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        with patch.object(source, "_fetch_snapshots", side_effect=Exception("network error")):
            await source._poll_once()  # Should not raise

        assert cache.get_price("AAPL") is None  # No update happened

    async def test_timestamp_conversion(self):
        """Test that trade timestamps are converted from nanoseconds to seconds."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,
        )
        source._tickers = ["AAPL"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        mock_snapshots = [_make_snapshot("AAPL", 190.50, 1707580800000000000)]

        with patch.object(source, "_fetch_snapshots", return_value=mock_snapshots):
            await source._poll_once()

        update = cache.get("AAPL")
        assert update is not None
        assert update.timestamp == 1707580800.0  # Converted to seconds

    async def test_add_ticker(self):
        """Test adding a ticker."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.add_ticker("AAPL")
        assert "AAPL" in source.get_tickers()

    async def test_add_ticker_uppercase_normalization(self):
        """Test that tickers are normalized to uppercase."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.add_ticker("aapl")
        assert "AAPL" in source.get_tickers()

    async def test_add_ticker_strips_whitespace(self):
        """Test that ticker whitespace is stripped."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.add_ticker("  AAPL  ")
        assert "AAPL" in source.get_tickers()

    async def test_remove_ticker(self):
        """Test removing a ticker."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)
        source._tickers = ["AAPL", "GOOGL"]
        cache.update("AAPL", 190.00)

        await source.remove_ticker("AAPL")
        assert "AAPL" not in source.get_tickers()
        assert cache.get("AAPL") is None

    async def test_get_tickers(self):
        """Test getting the list of active tickers."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)
        source._tickers = ["AAPL", "GOOGL"]

        tickers = source.get_tickers()
        assert tickers == ["AAPL", "GOOGL"]

    async def test_empty_tickers_skips_poll(self):
        """Test that polling is skipped when there are no tickers."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)
        source._tickers = []

        # Should not call _fetch_snapshots
        with patch.object(source, "_fetch_snapshots") as mock_fetch:
            await source._poll_once()
            mock_fetch.assert_not_called()

    async def test_stop_is_idempotent(self):
        """Test that stop() can be called multiple times."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.stop()
        await source.stop()  # Should not raise

    async def test_stop_cancels_task(self):
        """Test that stop() cancels the polling task."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache, poll_interval=10.0)

        # Mock the client and start
        with patch("app.market.massive_client.RESTClient"):
            with patch.object(source, "_fetch_snapshots", return_value=[]):
                await source.start(["AAPL"])

        # Verify task is running
        assert source._task is not None
        assert not source._task.done()

        # Stop and verify task is cancelled
        await source.stop()
        assert source._task is None

    async def test_start_immediate_poll(self):
        """Test that start() does an immediate poll before starting the loop."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache, poll_interval=60.0)

        mock_snapshots = [_make_snapshot("AAPL", 190.50, 1707580800000000000)]

        with patch("app.market.massive_client.RESTClient"):
            with patch.object(source, "_fetch_snapshots", return_value=mock_snapshots):
                await source.start(["AAPL"])

        # Cache should have data immediately from the first poll
        assert cache.get_price("AAPL") == 190.50

        await source.stop()
