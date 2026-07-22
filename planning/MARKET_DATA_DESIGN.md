# Market Data Backend — Detailed Design

Implementation-level design for FinAlly's market data subsystem: the unified `MarketDataSource`
interface, the thread-safe `PriceCache` that sits between producers and consumers, the GBM
simulator, the Massive (Polygon.io) REST client, and the SSE endpoint that streams all of it to
the browser.

**Status: implemented.** Everything below reflects the actual code in `backend/app/market/`
(8 modules) and its test suite in `backend/tests/market/` (73 tests, 84% coverage). This document
exists so downstream agents — the ones building portfolio, watchlist, and chat — have a single
place to read the contract and see working code, without having to read `MARKET_INTERFACE.md`,
`MARKET_SIMULATOR.md`, and `MASSIVE_API.md` (in `planning/archive/`) separately. Consult those
archived documents for the *why* behind each decision in more depth; this document is the
implementation reference.

---

## Table of Contents

1. [Architecture](#1-architecture)
2. [File Structure](#2-file-structure)
3. [`PriceUpdate` — the data model](#3-priceupdate--the-data-model)
4. [`PriceCache` — the shared seam](#4-pricecache--the-shared-seam)
5. [`MarketDataSource` — the abstract interface](#5-marketdatasource--the-abstract-interface)
6. [Seed prices & correlation parameters](#6-seed-prices--correlation-parameters)
7. [`GBMSimulator` and `SimulatorDataSource`](#7-gbmsimulator-and-simulatordatasource)
8. [`MassiveDataSource`](#8-massivedatasource)
9. [`create_market_data_source` — the factory](#9-create_market_data_source--the-factory)
10. [SSE streaming endpoint](#10-sse-streaming-endpoint)
11. [Wiring into FastAPI (for the backend agent)](#11-wiring-into-fastapi-for-the-backend-agent)
12. [Watchlist coordination](#12-watchlist-coordination)
13. [Testing](#13-testing)
14. [Error handling & edge cases](#14-error-handling--edge-cases)
15. [Configuration summary](#15-configuration-summary)

---

## 1. Architecture

Two producers with very different characteristics (in-process simulation vs. rate-limited REST
polling) must look identical to consumers (SSE stream, portfolio valuation, trade execution).
The seam that makes that possible is a shared in-memory cache, not a method call — sources *push*
into it on their own schedule, consumers *read* from it on theirs.

```
┌──────────────────────┐
│ create_market_data_  │   MASSIVE_API_KEY set and non-empty?
│      source()        │
└──────────┬───────────┘
           │
    ┌──────┴──────┐
    ▼             ▼
Simulator     Massive
DataSource    DataSource
  (500ms         (15s
  in-process)     REST poll)
    │             │
    └──────┬──────┘
           │  writes (push)
           ▼
    ┌─────────────┐
    │ PriceCache  │   thread-safe, versioned
    └──────┬──────┘
           │  reads (pull)
     ┌─────┼─────────────┬──────────────┐
     ▼     ▼             ▼              ▼
   SSE   Portfolio    Trade exec    Snapshot task
```

Both implementations satisfy the same `MarketDataSource` ABC. Nothing downstream — the SSE
endpoint, portfolio valuation, trade execution — knows or cares which one is running.

---

## 2. File Structure

```
backend/
  app/
    market/
      __init__.py         # Re-exports the public API
      models.py            # PriceUpdate dataclass
      cache.py              # PriceCache (thread-safe in-memory store)
      interface.py          # MarketDataSource ABC
      seed_prices.py        # SEED_PRICES, TICKER_PARAMS, DEFAULT_PARAMS, correlation constants
      simulator.py           # GBMSimulator + SimulatorDataSource
      massive_client.py       # extract_price/extract_timestamp + MassiveDataSource
      factory.py               # create_market_data_source()
      stream.py                 # SSE endpoint (FastAPI router factory)
  market_data_demo.py     # Rich terminal dashboard demo (`uv run market_data_demo.py`)
  tests/
    market/
      test_models.py
      test_cache.py
      test_simulator.py
      test_simulator_source.py
      test_factory.py
      test_massive.py
```

`app.market.__init__` re-exports the public surface so the rest of the backend imports from
`app.market` without reaching into submodules:

```python
from app.market import PriceCache, PriceUpdate, MarketDataSource, create_market_data_source
```

---

## 3. `PriceUpdate` — the data model

**`app/market/models.py`**

The only data structure that leaves the market data layer. Every downstream consumer works
exclusively with this type.

```python
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable snapshot of a single ticker's price at a point in time."""

    ticker: str
    price: float
    previous_price: float
    timestamp: float = field(default_factory=time.time)  # Unix seconds

    @property
    def change(self) -> float:
        """Absolute price change from previous update."""
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        """Percentage change from previous update."""
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> str:
        """'up', 'down', or 'flat'."""
        if self.price > self.previous_price:
            return "up"
        elif self.price < self.previous_price:
            return "down"
        return "flat"

    def to_dict(self) -> dict:
        """Serialize for JSON / SSE transmission."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction,
        }
```

Design points:

- **`frozen=True, slots=True`** — cheap to create, safe to hand to multiple readers concurrently,
  impossible to mutate accidentally inside a stream generator.
- **`previous_price` is carried, not looked up.** The frontend needs it to drive the green/red
  flash animation; embedding it means an SSE payload is self-contained even if a client missed
  the prior tick.
- **`change`, `change_percent`, `direction` are derived properties**, never stored fields — they
  can never disagree with the prices that produced them.
- **Timestamps are always Unix seconds as a float.** Massive returns a mix of milliseconds and
  nanoseconds (§8); conversion happens once, inside the Massive client, and nowhere else.

---

## 4. `PriceCache` — the shared seam

**`app/market/cache.py`**

A dict behind a lock, plus a version counter. Producers write, consumers read; no direct coupling
between the two.

```python
from __future__ import annotations

import time
from threading import Lock

from .models import PriceUpdate


class PriceCache:
    """Thread-safe in-memory cache of the latest price for each ticker.

    Writers: SimulatorDataSource or MassiveDataSource (one at a time).
    Readers: SSE streaming endpoint, portfolio valuation, trade execution.
    """

    def __init__(self) -> None:
        self._prices: dict[str, PriceUpdate] = {}
        self._lock = Lock()
        self._version: int = 0  # Monotonically increasing; bumped on every update

    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate:
        """Record a new price for a ticker. Returns the created PriceUpdate.

        Automatically computes direction and change from the previous price.
        If this is the first update for the ticker, previous_price == price (direction='flat').
        """
        with self._lock:
            ts = timestamp or time.time()
            prev = self._prices.get(ticker)
            previous_price = prev.price if prev else price

            update = PriceUpdate(
                ticker=ticker,
                price=round(price, 2),
                previous_price=round(previous_price, 2),
                timestamp=ts,
            )
            self._prices[ticker] = update
            self._version += 1
            return update

    def get(self, ticker: str) -> PriceUpdate | None:
        """Get the latest price for a single ticker, or None if unknown."""
        with self._lock:
            return self._prices.get(ticker)

    def get_all(self) -> dict[str, PriceUpdate]:
        """Snapshot of all current prices. Returns a shallow copy."""
        with self._lock:
            return dict(self._prices)

    def get_price(self, ticker: str) -> float | None:
        """Convenience: get just the price float, or None."""
        update = self.get(ticker)
        return update.price if update else None

    def remove(self, ticker: str) -> None:
        """Remove a ticker from the cache (e.g., when removed from watchlist)."""
        with self._lock:
            self._prices.pop(ticker, None)

    @property
    def version(self) -> int:
        """Current version counter. Useful for SSE change detection."""
        return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: str) -> bool:
        with self._lock:
            return ticker in self._prices
```

Design points:

- **`update()` computes `previous_price` itself** from whatever it already holds. Sources supply
  only a raw price and never have to track prior state; both sources get identical change
  semantics for free.
- **`threading.Lock`, not `asyncio.Lock`.** The Massive client runs its blocking HTTP call in a
  worker thread via `asyncio.to_thread`; a plain `Lock` is correct across both the event loop and
  that thread. Each critical section is a few dict operations, so contention is negligible.
- **`get_all()` returns a shallow copy**, so an SSE generator can iterate it while a poll writes
  concurrently. Safe because `PriceUpdate` is frozen.
- **`version` is a monotonic counter bumped on every write.** The SSE generator compares it
  against the version it last sent and skips the frame if unchanged — this turns 30 identical
  500ms frames between Massive polls into 1. This is the single most valuable line in the
  streaming path (§10).
- **Prices are rounded to 2 decimals on write**, once, so every consumer sees the same value and
  cent-level drift cannot accumulate differently in different places.

---

## 5. `MarketDataSource` — the abstract interface

**`app/market/interface.py`**

Five methods — all the coordination the rest of the app needs. Deliberately *not* a
`get_price(ticker)` pull API: that shape would issue an HTTP call per ticker per request,
exhausting a 5 calls/min Massive budget instantly, and would put network latency on the trade
path. Price retrieval belongs to the cache; this interface is purely about subscription lifecycle.

```python
from __future__ import annotations

from abc import ABC, abstractmethod


class MarketDataSource(ABC):
    """Contract for market data providers.

    Implementations push price updates into a shared PriceCache on their own
    schedule. Downstream code never calls the data source directly for prices —
    it reads from the cache.

    Lifecycle:
        source = create_market_data_source(cache)
        await source.start(["AAPL", "GOOGL", ...])
        # ... app runs ...
        await source.add_ticker("TSLA")
        await source.remove_ticker("GOOGL")
        # ... app shutting down ...
        await source.stop()
    """

    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Begin producing price updates for the given tickers.

        Starts a background task that periodically writes to the PriceCache.
        Must be called exactly once. Calling start() twice is undefined behavior.
        """

    @abstractmethod
    async def stop(self) -> None:
        """Stop the background task and release resources.

        Safe to call multiple times. After stop(), the source will not write
        to the cache again.
        """

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Add a ticker to the active set. No-op if already present.

        The next update cycle will include this ticker.
        """

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Remove a ticker from the active set. No-op if not present.

        Also removes the ticker from the PriceCache.
        """

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Return the current list of actively tracked tickers."""
```

Contract details that matter to callers:

- `start()` must **seed the cache before returning**, so the first SSE connection has data
  immediately instead of an empty first frame. Both implementations honor this.
- `stop()` is idempotent and must not raise — safe to call from a `finally` block during shutdown.
- `add_ticker` / `remove_ticker` are `async` purely for interface uniformity — the simulator's
  implementations do no awaiting; the Massive client's do not either (they only mutate a list).
- `remove_ticker` also evicts from the cache, so a removed ticker stops appearing in SSE payloads.
- Tickers should be normalized to uppercase at the API boundary (routes), not inside the sources.

---

## 6. Seed prices & correlation parameters

**`app/market/seed_prices.py`**

Constants only — no logic, no imports beyond stdlib. Shared by the simulator for initial prices,
GBM parameters, and the correlation structure used to build the Cholesky matrix.

```python
"""Seed prices and per-ticker parameters for the market simulator."""

# Realistic starting prices for the default watchlist (as of project creation)
SEED_PRICES: dict[str, float] = {
    "AAPL": 190.00,
    "GOOGL": 175.00,
    "MSFT": 420.00,
    "AMZN": 185.00,
    "TSLA": 250.00,
    "NVDA": 800.00,
    "META": 500.00,
    "JPM": 195.00,
    "V": 280.00,
    "NFLX": 600.00,
}

# Per-ticker GBM parameters
# sigma: annualized volatility (higher = more price movement)
# mu: annualized drift / expected return
TICKER_PARAMS: dict[str, dict[str, float]] = {
    "AAPL": {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT": {"sigma": 0.20, "mu": 0.05},
    "AMZN": {"sigma": 0.28, "mu": 0.05},
    "TSLA": {"sigma": 0.50, "mu": 0.03},  # High volatility
    "NVDA": {"sigma": 0.40, "mu": 0.08},  # High volatility, strong drift
    "META": {"sigma": 0.30, "mu": 0.05},
    "JPM": {"sigma": 0.18, "mu": 0.04},  # Low volatility (bank)
    "V": {"sigma": 0.17, "mu": 0.04},  # Low volatility (payments)
    "NFLX": {"sigma": 0.35, "mu": 0.05},
}

# Default parameters for tickers not in the list above (dynamically added)
DEFAULT_PARAMS: dict[str, float] = {"sigma": 0.25, "mu": 0.05}

# Correlation groups for the simulator's Cholesky decomposition
# Tickers in the same group have higher intra-group correlation
CORRELATION_GROUPS: dict[str, set[str]] = {
    "tech": {"AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "NFLX"},
    "finance": {"JPM", "V"},
}

# Correlation coefficients
INTRA_TECH_CORR = 0.6  # Tech stocks move together
INTRA_FINANCE_CORR = 0.5  # Finance stocks move together
CROSS_GROUP_CORR = 0.3  # Between sectors / unknown tickers
TSLA_CORR = 0.3  # TSLA does its own thing
```

The `sigma` spread from 0.17 (V) to 0.50 (TSLA) — a nearly 3× difference in tick magnitude — is
what gives each row on screen its own personality. **Unknown tickers** (added at runtime, not in
`SEED_PRICES`) get a random seed price in `$50–$300` and `DEFAULT_PARAMS`, per `PLAN.md` §6.

The invariant to preserve if these values are ever edited: **all correlations stay ≥ 0 and
comfortably below 1.** `np.linalg.cholesky` raises `LinAlgError` on a matrix that isn't positive
definite; negative correlations or a value near 1.0 are what would break the factorization. With
every off-diagonal a positive constant in `{0.3, 0.5, 0.6}` and a unit diagonal, this structure is
safe for any `n` at these magnitudes.

---

## 7. `GBMSimulator` and `SimulatorDataSource`

**`app/market/simulator.py`**

Two classes with a clean split of responsibility:

| Class | Responsibility | Knows about |
|---|---|---|
| `GBMSimulator` | The maths. Pure, synchronous, no I/O. | Prices, params, correlation |
| `SimulatorDataSource` | The lifecycle. Async task, writes to cache. | `PriceCache`, asyncio |

`GBMSimulator` has no `async`, no cache reference, and no clock — it's a state machine advanced by
calling `step()`. That makes the statistics testable in a tight synchronous loop over a million
steps, with no event loop and no timing involved.

### 7.1 The math

Standard geometric Brownian motion, over a step `dt`:

```
S(t+dt) = S(t) · exp( (μ − σ²/2)·dt  +  σ·√dt·Z )
```

- **Multiplicative**, so price can never reach zero or go negative — no clamping needed.
- **`−σ²/2` is the Itô correction.** Without it, `exp`'s convexity would make `E[S(t)]` drift
  upward even at `μ = 0`. Easy to omit, impossible to spot by eye — worth remembering if this
  code is ever touched.

`dt` is derived from wall-clock trading time so the tick interval and volatility figures stay
independently meaningful:

```python
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800
DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR   # ~8.48e-8, for a 500ms tick
```

For AAPL at $190 with `σ = 0.22`, one standard deviation per tick is
`190 × 0.22 × √8.48e-8 ≈ $0.012` — sub-cent to just over a cent per tick, about $0.13 accumulated
over a minute (120 ticks), about $1 over an hour. A realistic intraday trajectory.

### 7.2 Correlation via Cholesky

Ten tickers drawing independent randomness look like ten unrelated squiggles. Real tech names
move together. Build a correlation matrix from sector membership, factor it as `C = L·Lᵀ`, and
transform independent draws: `z_correlated = L @ z_independent` has covariance `L·Lᵀ = C` — exactly
the correlation structure asked for.

The `_pairwise_correlation` check order matters: **TSLA is checked first** and overrides its tech
group membership, since TSLA's real behavior is famously idiosyncratic and shouldn't co-move with
the rest of tech at 0.6.

The Cholesky matrix is rebuilt on every ticker add/remove (`O(n²)` to build, `O(n³)` to factor —
microseconds at `n < 50`), never inside the hot `step()` loop.

### 7.3 Random shock events

Pure GBM at 500ms is visually monotonous. Each ticker independently has a small chance per tick of
a sudden 2–5% move:

```python
if random.random() < self._event_prob:          # default 0.001
    shock = random.uniform(0.02, 0.05) * random.choice([-1, 1])
    self._prices[ticker] *= 1 + shock
```

At the default `event_probability=0.001`, with 10 tickers at 2 ticks/sec, expect roughly one event
every 50 seconds somewhere on the board — frequent enough to see within the first minute of a
demo, rare enough per ticker (~once per 8 minutes) to read as an event rather than a malfunction.
The shock is multiplicative and applied *after* the diffusion step, so it composes with GBM,
preserves positivity, and persists rather than reverting — like a real news shock.

### 7.4 `GBMSimulator`

```python
from __future__ import annotations

import asyncio
import logging
import math
import random

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource
from .seed_prices import (
    CORRELATION_GROUPS,
    CROSS_GROUP_CORR,
    DEFAULT_PARAMS,
    INTRA_FINANCE_CORR,
    INTRA_TECH_CORR,
    SEED_PRICES,
    TICKER_PARAMS,
    TSLA_CORR,
)

logger = logging.getLogger(__name__)


class GBMSimulator:
    """Geometric Brownian Motion simulator for correlated stock prices.

    Math:
        S(t+dt) = S(t) * exp((mu - sigma^2/2) * dt + sigma * sqrt(dt) * Z)
    """

    TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800
    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR  # ~8.48e-8

    def __init__(
        self,
        tickers: list[str],
        dt: float = DEFAULT_DT,
        event_probability: float = 0.001,
    ) -> None:
        self._dt = dt
        self._event_prob = event_probability

        self._tickers: list[str] = []
        self._prices: dict[str, float] = {}
        self._params: dict[str, dict[str, float]] = {}
        self._cholesky: np.ndarray | None = None

        for ticker in tickers:
            self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    # --- Public API ---

    def step(self) -> dict[str, float]:
        """Advance all tickers by one time step. Returns {ticker: new_price}.

        Hot path — called every 500ms. Keep it fast.
        """
        n = len(self._tickers)
        if n == 0:
            return {}

        z_independent = np.random.standard_normal(n)
        z_correlated = self._cholesky @ z_independent if self._cholesky is not None else z_independent

        result: dict[str, float] = {}
        for i, ticker in enumerate(self._tickers):
            params = self._params[ticker]
            mu, sigma = params["mu"], params["sigma"]

            drift = (mu - 0.5 * sigma**2) * self._dt
            diffusion = sigma * math.sqrt(self._dt) * z_correlated[i]
            self._prices[ticker] *= math.exp(drift + diffusion)

            if random.random() < self._event_prob:
                shock_magnitude = random.uniform(0.02, 0.05)
                shock_sign = random.choice([-1, 1])
                self._prices[ticker] *= 1 + shock_magnitude * shock_sign
                logger.debug(
                    "Random event on %s: %.1f%% %s",
                    ticker, shock_magnitude * 100, "up" if shock_sign > 0 else "down",
                )

            result[ticker] = round(self._prices[ticker], 2)

        return result

    def add_ticker(self, ticker: str) -> None:
        """Add a ticker to the simulation. Rebuilds the correlation matrix."""
        if ticker in self._prices:
            return
        self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    def remove_ticker(self, ticker: str) -> None:
        """Remove a ticker from the simulation. Rebuilds the correlation matrix."""
        if ticker not in self._prices:
            return
        self._tickers.remove(ticker)
        del self._prices[ticker]
        del self._params[ticker]
        self._rebuild_cholesky()

    def get_price(self, ticker: str) -> float | None:
        return self._prices.get(ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- Internals ---

    def _add_ticker_internal(self, ticker: str) -> None:
        """Add without rebuilding Cholesky (used for batch initialization)."""
        if ticker in self._prices:
            return
        self._tickers.append(ticker)
        self._prices[ticker] = SEED_PRICES.get(ticker, random.uniform(50.0, 300.0))
        self._params[ticker] = TICKER_PARAMS.get(ticker, dict(DEFAULT_PARAMS))  # dict() copies!

    def _rebuild_cholesky(self) -> None:
        """O(n^2) to build, O(n^3) to factor. n < 50 in practice: microseconds."""
        n = len(self._tickers)
        if n <= 1:
            self._cholesky = None  # nothing to correlate
            return

        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                rho = self._pairwise_correlation(self._tickers[i], self._tickers[j])
                corr[i, j] = corr[j, i] = rho

        self._cholesky = np.linalg.cholesky(corr)

    @staticmethod
    def _pairwise_correlation(t1: str, t2: str) -> float:
        tech, finance = CORRELATION_GROUPS["tech"], CORRELATION_GROUPS["finance"]

        if t1 == "TSLA" or t2 == "TSLA":   # checked first: overrides tech membership
            return TSLA_CORR
        if t1 in tech and t2 in tech:
            return INTRA_TECH_CORR
        if t1 in finance and t2 in finance:
            return INTRA_FINANCE_CORR
        return CROSS_GROUP_CORR
```

Two details worth preserving if this code is ever edited:

- `_prices` holds **full precision** internally; only the value returned from `step()` is
  rounded. Rounding the stored state would inject a systematic bias that compounds over
  thousands of ticks.
- `dict(DEFAULT_PARAMS)` in `_add_ticker_internal` **copies** the dict — without it, every
  dynamically-added unknown ticker would share one mutable params object.
- The ordering of `_tickers` is load-bearing: index `i` in the list must be index `i` in the
  Cholesky matrix. `add_ticker`/`remove_ticker` mutate the list and immediately rebuild, so they
  can never drift apart.

### 7.5 `SimulatorDataSource`

The async wrapper implementing `MarketDataSource`.

```python
class SimulatorDataSource(MarketDataSource):
    """MarketDataSource backed by the GBM simulator.

    Runs a background asyncio task that calls GBMSimulator.step() every
    `update_interval` seconds and writes results to the PriceCache.
    """

    def __init__(
        self,
        price_cache: PriceCache,
        update_interval: float = 0.5,
        event_probability: float = 0.001,
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_prob = event_probability
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None

    async def start(self, tickers: list[str]) -> None:
        self._sim = GBMSimulator(tickers=tickers, event_probability=self._event_prob)
        # Seed the cache with initial prices so SSE has data immediately
        for ticker in tickers:
            price = self._sim.get_price(ticker)
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
        self._task = asyncio.create_task(self._run_loop(), name="simulator-loop")
        logger.info("Simulator started with %d tickers", len(tickers))

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Simulator stopped")

    async def add_ticker(self, ticker: str) -> None:
        if self._sim:
            self._sim.add_ticker(ticker)
            price = self._sim.get_price(ticker)   # seed cache immediately, don't wait 500ms
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
            logger.info("Simulator: added ticker %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        if self._sim:
            self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)
        logger.info("Simulator: removed ticker %s", ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers() if self._sim else []

    async def _run_loop(self) -> None:
        """Core loop: step the simulation, write to cache, sleep."""
        while True:
            try:
                if self._sim:
                    for ticker, price in self._sim.step().items():
                        self._cache.update(ticker=ticker, price=price)
            except Exception:
                logger.exception("Simulator step failed")
            await asyncio.sleep(self._interval)
```

Three details that matter:

- **The cache is seeded in `start()` before the task spawns**, so the first SSE frame has prices,
  not an empty object.
- **`try` wraps the loop body, not the whole loop.** A single bad step logs and continues; it
  never terminates the price feed for the life of the process.
- **`add_ticker` seeds the cache immediately** instead of waiting up to 500ms for the next tick —
  a newly watched ticker renders a price on first paint rather than a dash.
- `asyncio.sleep(self._interval)` after the work means the true period is `interval + step_time`.
  With ten tickers `step()` takes tens of microseconds, so drift is negligible; a fixed-rate
  scheduler would be more "correct" and is not worth the complexity for a visual simulation.

---

## 8. `MassiveDataSource`

**`app/market/massive_client.py`**

Polls Massive's (formerly Polygon.io's) full-market-snapshot endpoint for all tracked tickers in
**one call per cycle**. Massive's `RESTClient` is synchronous (`requests`/`urllib3`), so every
call must go through `asyncio.to_thread` or it will block the event loop and freeze every SSE
connection in the process.

### 8.1 Price and timestamp extraction

`last_trade` is absent on Basic/Starter plans (no trade-level data). A client that reads
`snap.last_trade.price` unconditionally raises `AttributeError` on every ticker. Resolve in
priority order, most-live first, and fail soft (`None`) rather than raising:

```python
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
```

Using `getattr(..., None)` throughout (rather than `try`/`except AttributeError`) means one
malformed snapshot object can't raise and abort the whole poll cycle — it just yields `None` and
gets skipped downstream.

### 8.2 `MassiveDataSource`

```python
class MassiveDataSource(MarketDataSource):
    """MarketDataSource backed by the Massive (Polygon.io) REST API.

    Polls GET /v2/snapshot/locale/us/markets/stocks/tickers for all watched
    tickers in a single API call, then writes results to the PriceCache.

    Rate limits:
      - Free tier: 5 req/min -> poll every 15s (default)
      - Paid tiers: higher limits -> poll every 2-5s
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

        await self._poll_once()  # immediate first poll so the cache has data right away

        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info(
            "Massive poller started: %d tickers, %.1fs interval", len(tickers), self._interval,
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
            # RESTClient is synchronous -- never call it on the event loop.
            snapshots = await asyncio.to_thread(self._fetch_snapshots)
            processed = 0
            for snap in snapshots:
                ticker = getattr(snap, "ticker", None)
                price = extract_price(snap)
                if not ticker or price is None:
                    logger.warning("Skipping snapshot with no usable price: %s", ticker or "???")
                    continue
                self._cache.update(ticker=ticker, price=price, timestamp=extract_timestamp(snap))
                processed += 1
            logger.debug("Massive poll: updated %d/%d tickers", processed, len(self._tickers))

        except Exception as e:
            logger.error("Massive poll failed: %s", e)
            # Don't re-raise -- the loop retries on the next interval.
            # Common failures: 401 (bad key), 429 (rate limit), network errors.

    def _fetch_snapshots(self) -> list:
        """Synchronous call to the Massive REST API. Runs in a thread."""
        return self._client.get_snapshot_all(
            market_type=SnapshotMarketType.STOCKS,
            tickers=self._tickers,
        )
```

Rules the simulator doesn't need:

1. **Every client call goes through `asyncio.to_thread`.** A 10-second read timeout on the event
   loop would freeze every SSE stream in the process.
2. **A failed poll is not an error condition for the app.** Log it, return, keep whatever the
   cache already has, retry on the next interval. The UI shows slightly stale prices instead of
   going blank.
3. **`add_ticker` only appends to the list.** The new ticker appears in the *next* poll's
   `tickers=` parameter — there's no immediate fetch, because that would be an extra API call
   against a 5/min budget every time the user edits the watchlist.
4. **`get_snapshot_all` silently omits unknown/inactive tickers** rather than erroring. Always
   iterate the response and match by `snap.ticker`; never zip it positionally against the request
   list.

### 8.3 Access & plans reference

| Item | Value |
|---|---|
| Python package | `massive` (PyPI) |
| Auth | `Authorization: Bearer <API_KEY>` — `RESTClient(api_key=...)` reads `MASSIVE_API_KEY` automatically if not passed |
| Endpoint used | `GET /v2/snapshot/locale/us/markets/stocks/tickers` via `client.get_snapshot_all(market_type=SnapshotMarketType.STOCKS, tickers=[...])` |
| Free tier | 5 calls/min, end-of-day data only, no `last_trade` → poll every 15s, price falls back to `min`/`day`/`prev_day` close |
| Paid tiers | Unlimited calls, 15-min-delayed or real-time `last_trade` → poll every 2–5s is safe |
| Timestamp units | `Agg`/`MinuteSnapshot` timestamps are **milliseconds**; `LastTrade.sip_timestamp` and `TickerSnapshot.updated` are **nanoseconds** — normalize once, at the boundary |

Full endpoint catalogue, raw JSON shapes, and the WebSocket-vs-REST tradeoff analysis live in
`planning/archive/MASSIVE_API.md` — this section is the subset actually used.

---

## 9. `create_market_data_source` — the factory

**`app/market/factory.py`**

The entire switch between real and simulated data.

```python
from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource
from .massive_client import MassiveDataSource
from .simulator import SimulatorDataSource

logger = logging.getLogger(__name__)


def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    """Create the appropriate market data source based on environment variables.

    - MASSIVE_API_KEY set and non-empty -> MassiveDataSource (real market data)
    - Otherwise -> SimulatorDataSource (GBM simulation)

    Returns an unstarted source. Caller must await source.start(tickers).
    """
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()

    if api_key:
        logger.info("Market data source: Massive API (real data)")
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)
    else:
        logger.info("Market data source: GBM Simulator")
        return SimulatorDataSource(price_cache=price_cache)
```

- **`.strip()` matters.** `MASSIVE_API_KEY=` in `.env` yields `""`; a stray trailing space yields
  `" "`. Both must mean "not set," or a user with a commented-out key gets 401s instead of falling
  back to the simulator.
- **The simulator is the default**, not a fallback after a failed connection attempt. No key means
  no network call, no startup delay.
- **The factory is synchronous and side-effect free.** Everything that touches the network or
  spawns a background task happens in `await start()`, under the caller's control (the FastAPI
  lifespan handler). This also makes the factory trivially unit-testable.
- There is deliberately no `MARKET_SOURCE=simulator|massive` override — the key's presence already
  carries the intent, and a second knob could contradict the first.

Usage:

```python
price_cache = PriceCache()
source = create_market_data_source(price_cache)  # reads MASSIVE_API_KEY
await source.start(["AAPL", "GOOGL", "MSFT", ...])
```

---

## 10. SSE streaming endpoint

**`app/market/stream.py`**

A FastAPI route that holds open a long-lived `text/event-stream` connection and pushes price
updates to the client.

```python
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/stream", tags=["streaming"])


def create_stream_router(price_cache: PriceCache) -> APIRouter:
    """Create the SSE streaming router with a reference to the price cache.

    This factory pattern injects the PriceCache without module-level globals.
    """

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        """SSE endpoint for live price updates.

        Streams all tracked ticker prices every ~500ms. The client connects
        with EventSource and receives events shaped:

            data: {"AAPL": {"ticker": "AAPL", "price": 190.50, ...}, ...}

        Includes a retry directive so the browser auto-reconnects on
        disconnection (EventSource built-in behavior).
        """
        return StreamingResponse(
            _generate_events(price_cache, request),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",  # disable nginx buffering if ever proxied
            },
        )

    return router


async def _generate_events(
    price_cache: PriceCache,
    request: Request,
    interval: float = 0.5,
) -> AsyncGenerator[str, None]:
    """Async generator that yields SSE-formatted price events.

    Sends all prices every `interval` seconds, but only when the cache version
    changed since the last send. Stops when the client disconnects.
    """
    yield "retry: 1000\n\n"  # browser reconnect delay if the connection drops

    last_version = -1
    client_ip = request.client.host if request.client else "unknown"
    logger.info("SSE client connected: %s", client_ip)

    try:
        while True:
            if await request.is_disconnected():
                logger.info("SSE client disconnected: %s", client_ip)
                break

            current_version = price_cache.version
            if current_version != last_version:
                last_version = current_version
                prices = price_cache.get_all()

                if prices:
                    data = {ticker: update.to_dict() for ticker, update in prices.items()}
                    yield f"data: {json.dumps(data)}\n\n"

            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        logger.info("SSE stream cancelled for: %s", client_ip)
```

### Wire format

```
data: {"AAPL":{"ticker":"AAPL","price":190.50,"previous_price":190.42,"timestamp":1707580800.5,"change":0.08,"change_percent":0.042,"direction":"up"},"GOOGL":{"ticker":"GOOGL","price":175.12,...}}

```

Frontend consumption:

```javascript
const eventSource = new EventSource('/api/stream/prices');
eventSource.onmessage = (event) => {
    const prices = JSON.parse(event.data);
    // prices: { "AAPL": { ticker, price, previous_price, change, change_percent, direction, timestamp }, ... }
};
```

### Why poll-and-push, not event-driven

The endpoint polls `price_cache.version` on a fixed interval rather than being notified by the
data source. Simpler, and it produces predictable, evenly-spaced updates — the frontend
accumulates these into sparkline charts, and regular spacing keeps that visualization clean. The
version check means a 15-second Massive poll doesn't cost 30 redundant identical frames; it costs
one.

---

## 11. Wiring into FastAPI (for the backend agent)

**Not yet implemented** — `backend/app/market/` is complete and standalone; there is no
`app/main.py` yet. This section is the integration contract for whoever builds it.

One `PriceCache` and one `MarketDataSource` per process, created in the lifespan handler:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.market import PriceCache, create_market_data_source, create_stream_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)  # reads MASSIVE_API_KEY

    tickers = load_tracked_tickers()  # watchlist ∪ position tickers, from SQLite
    await source.start(tickers)

    app.state.price_cache = cache
    app.state.market_source = source
    try:
        yield
    finally:
        await source.stop()


app = FastAPI(title="FinAlly", lifespan=lifespan)
app.include_router(create_stream_router(cache))
```

The tracked set on startup is the **union of the watchlist and current position tickers**, per
`PLAN.md` §6 — so a held position keeps a live price after being removed from the watchlist, and
the portfolio can still be valued.

Route handlers reach the cache and source via `request.app.state`:

```python
@router.post("/api/portfolio/trade")
async def execute_trade(trade: TradeRequest, request: Request):
    price = request.app.state.price_cache.get_price(trade.ticker)
    if price is None:
        raise HTTPException(400, f"Price not yet available for {trade.ticker}")
    # ... execute at `price` ...


@router.post("/api/watchlist")
async def add_to_watchlist(body: TickerRequest, request: Request):
    ticker = body.ticker.upper().strip()
    db_add_watchlist(ticker)
    await request.app.state.market_source.add_ticker(ticker)
    return {"ticker": ticker}
```

Consumers always read the **cache**, never the source, for prices:

```python
def portfolio_value(cache: PriceCache, cash: float, positions: list) -> float:
    return cash + sum(
        p.quantity * (cache.get_price(p.ticker) or p.avg_cost)
        for p in positions
    )
```

The `or p.avg_cost` fallback covers the window before a newly added ticker's first price has
arrived — up to 15 seconds on the Massive path, effectively instant on the simulator path.

---

## 12. Watchlist coordination

When the watchlist changes — via the REST API or the LLM chat tool-call path — the market data
source must be told, so it tracks the right ticker set.

### Adding a ticker

```
POST /api/watchlist {ticker: "PYPL"}
  -> INSERT into watchlist table (SQLite)
  -> await source.add_ticker("PYPL")
       Simulator: adds to GBMSimulator, rebuilds Cholesky, seeds cache immediately
       Massive:   appends to tracked list, appears on the next poll (up to 15s)
  -> return success
```

### Removing a ticker — the position-aware case

If the user removes a ticker from the watchlist but still holds a position, the ticker must
**stay tracked** so portfolio valuation remains accurate (`PLAN.md` §6). The route must check for
an open position before evicting:

```python
@router.delete("/api/watchlist/{ticker}")
async def remove_from_watchlist(ticker: str, request: Request):
    ticker = ticker.upper().strip()
    db_remove_watchlist(ticker)

    if not has_position(ticker):   # only stop tracking if nothing is held
        await request.app.state.market_source.remove_ticker(ticker)

    return {"status": "ok"}
```

Symmetrically, when a position is fully closed (sold to zero) and the ticker isn't on the
watchlist either, that's the point to call `remove_ticker` — otherwise a fully-sold, unwatched
ticker keeps consuming a simulator/Massive slot forever.

---

## 13. Testing

The interface is the test seam. All 73 tests live under `backend/tests/market/`; run with
`uv run --extra dev pytest -v` from `backend/`.

| Module | Tests | Coverage | Focus |
|---|---|---|---|
| `test_models.py` | 11 | 100% | `PriceUpdate` derived properties, `to_dict()` |
| `test_cache.py` | 13 | 100% | update/get/remove, version monotonicity, first-write `flat` |
| `test_simulator.py` | 17 | 98% | GBM statistics, correlation, invariants |
| `test_simulator_source.py` | 10 | — | lifecycle: start/stop/add/remove against a real event loop |
| `test_factory.py` | 7 | 100% | env-var selection, blank-key handling |
| `test_massive.py` | 13 | 56%* | price/timestamp extraction, plan-tier fallback, poll resilience |

\* Lower coverage is expected and fine — the client's actual HTTP methods are mocked; nothing
hits the network in tests.

### Statistical tests (simulator math)

Run `step()` many times synchronously and check the *distribution*, not individual values.
Disable random events for these — a 2–5% jump is an enormous outlier next to a ~0.006% typical
tick and would swamp any variance estimate:

```python
def test_log_returns_match_target_volatility():
    sim = GBMSimulator(["AAPL"], event_probability=0.0)
    prices = [190.0]
    for _ in range(100_000):
        prices.append(sim.step()["AAPL"])

    log_returns = np.diff(np.log(prices))
    realised = log_returns.std() / math.sqrt(sim._dt)
    assert 0.20 < realised < 0.24  # target sigma 0.22, generous band


def test_tech_pair_correlates_more_than_cross_sector():
    sim = GBMSimulator(["AAPL", "MSFT", "JPM"], event_probability=0.0)
    series = {t: [] for t in ("AAPL", "MSFT", "JPM")}
    for _ in range(50_000):
        for t, p in sim.step().items():
            series[t].append(p)

    r = {t: np.diff(np.log(series[t])) for t in series}
    assert np.corrcoef(r["AAPL"], r["MSFT"])[0, 1] > np.corrcoef(r["AAPL"], r["JPM"])[0, 1]
```

### Cheap invariant tests

- Prices stay strictly positive over 10⁶ steps.
- `step()` returns exactly the tracked ticker set, no more, no less.
- `add_ticker`/`remove_ticker` keep `len(_tickers)` and the Cholesky dimension in agreement.
- `remove_ticker` on an untracked symbol is a no-op, not a `KeyError`.
- A single ticker (`_cholesky is None`) still steps correctly.
- Known tickers use their seed verbatim; unknown ones land in `[50, 300]`.

### Lifecycle conformance (run against both sources)

The most valuable pattern: parametrize the same lifecycle assertions across `SimulatorDataSource`
and a fake `MassiveDataSource`, so a divergence in semantics is caught by CI instead of discovered
in the demo:

```python
@pytest.mark.parametrize("make_source", [make_simulator, make_fake_massive])
async def test_start_seeds_cache_before_returning(make_source):
    cache = PriceCache()
    source = make_source(cache)
    await source.start(["AAPL", "MSFT"])
    assert cache.get_price("AAPL") is not None
    await source.stop()
```

### Massive client (never touches the network)

Feed fabricated snapshot objects to `extract_price`/`extract_timestamp` and to `_poll_once` (with
`_fetch_snapshots` patched) to assert: price-priority fallback across plan tiers, ns→s and ms→s
timestamp conversion, missing/malformed tickers skipped rather than crashing the cycle, and an
exception during fetch leaving the cache untouched:

```python
async def test_malformed_snapshot_skipped(monkeypatch):
    cache = PriceCache()
    source = MassiveDataSource(api_key="test-key", price_cache=cache, poll_interval=60.0)
    source._tickers = ["AAPL", "BAD"]

    good = MagicMock(ticker="AAPL")
    good.last_trade.price = 190.50
    bad = MagicMock(ticker="BAD", last_trade=None, min=None, day=None, prev_day=None)

    with patch.object(source, "_fetch_snapshots", return_value=[good, bad]):
        await source._poll_once()

    assert cache.get_price("AAPL") == 190.50
    assert cache.get_price("BAD") is None


async def test_api_error_does_not_crash(monkeypatch):
    cache = PriceCache()
    source = MassiveDataSource(api_key="test-key", price_cache=cache, poll_interval=60.0)
    source._tickers = ["AAPL"]

    with patch.object(source, "_fetch_snapshots", side_effect=Exception("network error")):
        await source._poll_once()  # must not raise

    assert cache.get_price("AAPL") is None
```

### Cache concurrency

`PriceCache` is exercised with concurrent writers from real `threading.Thread`s (not just asyncio
tasks) to validate the `threading.Lock` choice, plus `version` monotonicity and `remove` eviction
under contention.

---

## 14. Error handling & edge cases

| Scenario | Behavior |
|---|---|
| Empty watchlist at startup | `start([])` is valid for both sources: simulator produces no prices, Massive skips its poll. SSE sends no data until a ticker is added. |
| Trade requested for a ticker with no cached price yet | Route returns `400` with a clear message (`"Price not yet available for {ticker}"`) rather than crashing; this can happen in the up-to-15s window after adding a ticker on the Massive path. |
| `MASSIVE_API_KEY` set but invalid | First poll fails with 401; `_poll_once` logs and returns. The poller keeps retrying every interval — cheap, since it's already rate-limited. SSE keeps running with a possibly-empty cache; the fix is to correct `.env` and restart. |
| Massive returns 429 | Handled inside the `massive` package's own retry logic (`urllib3.Retry`, `retries=3`) before it ever reaches `_poll_once`; a poll that still fails after retries is treated like any other failed poll. |
| A single bad snapshot in a batch | `extract_price`/`extract_timestamp` degrade to `None`/`time.time()` rather than raising; `_poll_once` skips just that ticker and logs a warning, all others still process. |
| Simulator `step()` raises (should not happen, but) | Caught per-iteration in `_run_loop`; logged with `logger.exception`, loop continues on the next tick. |
| High ticker count | Cholesky rebuild is `O(n³)`; still microseconds at `n < 50`. Would need attention only if the app ever tracked hundreds of tickers, which is out of scope. |

---

## 15. Configuration summary

| Parameter | Location | Default | Description |
|---|---|---|---|
| `MASSIVE_API_KEY` | Environment variable | `""` (unset) | If non-empty after `.strip()`, use Massive; otherwise use the simulator |
| `update_interval` | `SimulatorDataSource.__init__` | `0.5` s | Time between simulator ticks |
| `event_probability` | `GBMSimulator.__init__` / `SimulatorDataSource.__init__` | `0.001` | Chance of a random shock per ticker per tick |
| `dt` | `GBMSimulator.__init__` | `~8.48e-8` | GBM time step, fraction of a trading year, derived from a 500ms tick |
| `poll_interval` | `MassiveDataSource.__init__` | `15.0` s | Time between Massive REST polls (free-tier safe) |
| SSE push interval | `_generate_events()` `interval` param | `0.5` s | Cadence the SSE loop checks `price_cache.version` |
| SSE retry directive | `_generate_events()` | `1000` ms | Browser `EventSource` reconnect delay on disconnect |

---

## Related documents

- `planning/MARKET_DATA_SUMMARY.md` — one-page status summary and review history
- `planning/archive/MARKET_INTERFACE.md` — deeper rationale for the interface/cache seam design
- `planning/archive/MARKET_SIMULATOR.md` — deeper rationale for the GBM/correlation/event model
- `planning/archive/MASSIVE_API.md` — full Massive/Polygon.io API reference, including endpoints
  this module doesn't use (grouped daily aggs, universal snapshot, WebSocket client)
- `planning/archive/MARKET_DATA_DESIGN.md` — the original pre-implementation draft of this
  document; superseded by this one, kept for history
