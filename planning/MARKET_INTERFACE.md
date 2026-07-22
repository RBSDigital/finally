# Market Data Interface — Unified Design

How FinAlly retrieves stock prices from either the Massive API or the built-in simulator behind a
single interface. Selection is by environment variable; nothing downstream knows which one is running.

Implemented in `backend/app/market/`.

---

## 1. The shape of the problem

Two producers with very different characteristics have to look identical to consumers:

| | Simulator | Massive |
|---|---|---|
| Cadence | 500 ms | 15 s (free tier) |
| Cost per update | Free | Rate-limited API call |
| Latency | Zero | Network round trip |
| Concurrency | Pure CPU, async-native | Blocking I/O, needs a thread |
| Failure mode | None | 401 / 429 / 5xx / timeout |
| Ticker set | Arbitrary | Must be real symbols |

Consumers — the SSE endpoint, portfolio valuation, trade execution — need none of that. They need
one question answered: *what is the latest price for ticker X?*

**The seam is a shared in-memory cache, not a method call.** Sources *push* into it on their own
schedule; consumers *read* from it on theirs. This decouples the two cadences completely: a 15-second
Massive poll still feeds a 500 ms SSE stream, it just repeats values between polls. Pulling from the
source on demand instead would either block the request path or blow the rate limit.

```
┌──────────────────────┐
│ create_market_data_  │  MASSIVE_API_KEY set?
│      source()        │
└──────────┬───────────┘
           │
    ┌──────┴──────┐
    ▼             ▼
Simulator     Massive
DataSource    DataSource
    │             │
    └──────┬──────┘
           │  writes (push)
           ▼
    ┌─────────────┐
    │ PriceCache  │  thread-safe, versioned
    └──────┬──────┘
           │  reads (pull)
     ┌─────┼─────────────┬──────────────┐
     ▼     ▼             ▼              ▼
   SSE   Portfolio    Trade exec    Snapshot task
```

---

## 2. `PriceUpdate` — the common currency

An immutable snapshot of one ticker at one instant. Both sources produce these; every consumer
receives these. `backend/app/market/models.py`.

```python
@dataclass(frozen=True, slots=True)
class PriceUpdate:
    ticker: str
    price: float
    previous_price: float
    timestamp: float                  # Unix SECONDS, always

    @property
    def change(self) -> float: ...
    @property
    def change_percent(self) -> float: ...
    @property
    def direction(self) -> str:       # 'up' | 'down' | 'flat'
        ...

    def to_dict(self) -> dict: ...    # JSON for SSE
```

Design points:

- **Frozen + slots** — cheap to create, safe to hand to multiple readers, impossible to mutate
  accidentally in a stream generator.
- **`previous_price` is carried, not looked up.** The frontend needs it to drive the green/red flash
  animation; embedding it means the SSE payload is self-contained and a client that missed the prior
  tick still animates correctly.
- **`direction` and `change` are derived properties**, not stored fields — no chance of them
  disagreeing with the prices.
- **Timestamps are always Unix seconds as a float.** Massive returns a mix of milliseconds and
  nanoseconds (see `MASSIVE_API.md` §4); conversion happens inside the Massive client and nowhere else.

---

## 3. `MarketDataSource` — the abstract interface

`backend/app/market/interface.py`. Five methods, all the coordination the app needs.

```python
class MarketDataSource(ABC):
    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Begin producing price updates. Starts a background task."""

    @abstractmethod
    async def stop(self) -> None:
        """Stop the background task. Idempotent."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Add to the active set. No-op if present."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Remove from the active set and from the cache. No-op if absent."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers."""
```

### Why this interface and not `get_price(ticker)`

A pull-style `async get_price(ticker) -> float` would be the obvious API and is the wrong one here:

- It would issue an HTTP call per ticker per request, exhausting a 5 calls/min budget instantly.
- It would put network latency on the trade-execution path.
- Consumers would each need their own caching, and their caches would drift.

Instead the interface is purely about **lifecycle and subscription**. Price *retrieval* is not on it
at all — that is the cache's job. The source's only output channel is the cache it was constructed with.

### Contract details

- `start()` is called **exactly once**, from the FastAPI lifespan handler. Calling it twice is
  undefined behaviour, not defended against.
- `start()` must **seed the cache before returning**, so the first SSE connection has data
  immediately rather than an empty first frame. The simulator seeds from its initial prices; the
  Massive client performs one synchronous poll.
- `stop()` is idempotent and must not raise, so it is safe in a `finally` block during shutdown.
- `add_ticker` / `remove_ticker` are async purely for interface uniformity — the simulator's
  implementations do no awaiting. They are called from watchlist and trade routes.
- `remove_ticker` also evicts from the cache, so a removed ticker stops appearing in the SSE payload.
- Tickers are normalised to uppercase at the boundary.

---

## 4. `PriceCache` — the shared seam

`backend/app/market/cache.py`. A dict behind a lock, plus a version counter.

```python
class PriceCache:
    def update(self, ticker, price, timestamp=None) -> PriceUpdate: ...
    def get(self, ticker) -> PriceUpdate | None: ...
    def get_all(self) -> dict[str, PriceUpdate]: ...
    def get_price(self, ticker) -> float | None: ...
    def remove(self, ticker) -> None: ...

    @property
    def version(self) -> int: ...
```

- **`update()` computes `previous_price` itself** from what it already holds. Sources supply only a
  raw price — they never have to track prior state, and both get identical change semantics for free.
  First update for a ticker sets `previous_price == price`, so direction is `flat` rather than a
  spurious spike from zero.
- **`threading.Lock`, not `asyncio.Lock`.** The Massive client runs its blocking HTTP call in a
  worker thread via `asyncio.to_thread`; a plain `Lock` is correct across both the event loop and
  that thread. Every critical section is a few dict operations, so contention is negligible.
- **`get_all()` returns a shallow copy**, so an SSE generator can iterate while a poll writes.
  Safe because `PriceUpdate` is frozen.
- **`version` is a monotonic counter bumped on every write.** The SSE generator compares it against
  the version it last sent and skips the frame if unchanged. With a 15-second Massive poll this turns
  30 identical 500 ms frames into 1 — the single most valuable line in the streaming path.
- **Prices are rounded to 2 decimals on write**, once, so every consumer sees the same value and
  cent-level drift cannot accumulate differently in different places.

---

## 5. `create_market_data_source` — the selector

`backend/app/market/factory.py`. The entire switch between real and simulated data.

```python
def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    """MASSIVE_API_KEY set and non-empty → Massive. Otherwise → simulator.

    Returns an unstarted source; the caller awaits start(tickers).
    """
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()

    if api_key:
        logger.info("Market data source: Massive API (real data)")
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)

    logger.info("Market data source: GBM Simulator")
    return SimulatorDataSource(price_cache=price_cache)
```

- **`.strip()` matters.** `MASSIVE_API_KEY=` in `.env` yields `""`; a stray space yields `" "`.
  Both must mean "not set", or a user with a commented-out key gets 401s instead of the simulator.
- **The simulator is the default**, not a fallback after a failed connection. No key means no attempt,
  no network, no startup delay.
- **The factory returns an unstarted source.** Construction is synchronous and side-effect free;
  everything that touches the network or spawns a task happens in `await start()`, under the lifespan
  handler's control. This also makes the factory trivially testable.
- **The log line names the active source at startup** — the first thing to check when prices look wrong.

Selection is deliberately *not* configurable beyond this. There is no `MARKET_SOURCE=simulator|massive`
override, because the key's presence already carries the intent and a second knob could contradict
the first.

---

## 6. Wiring into FastAPI

One cache and one source per process, created in the lifespan handler:

```python
@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)

    tickers = load_tracked_tickers()      # watchlist ∪ position tickers
    await source.start(tickers)

    app.state.price_cache = cache
    app.state.market_source = source
    try:
        yield
    finally:
        await source.stop()

app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(cache))
```

The tracked set is the **union of the watchlist and current position tickers**, per `PLAN.md` §6 —
so a position keeps a live price after being removed from the watchlist and the portfolio can still
be valued.

Routes that change that set must tell the source:

```python
@router.post("/api/watchlist")
async def add_to_watchlist(body: TickerRequest, request: Request):
    ticker = body.ticker.upper().strip()
    db_add_watchlist(ticker)
    await request.app.state.market_source.add_ticker(ticker)
    return {"ticker": ticker}
```

Removal must check the union before evicting — a ticker dropped from the watchlist but still held
stays tracked:

```python
@router.delete("/api/watchlist/{ticker}")
async def remove_from_watchlist(ticker: str, request: Request):
    ticker = ticker.upper().strip()
    db_remove_watchlist(ticker)
    if not has_position(ticker):
        await request.app.state.market_source.remove_ticker(ticker)
```

Consumers read the cache directly, never the source:

```python
def portfolio_value(cache: PriceCache) -> float:
    return cash + sum(p.quantity * (cache.get_price(p.ticker) or p.avg_cost)
                      for p in positions)
```

The `or p.avg_cost` fallback covers the window before a newly added ticker's first price arrives —
up to 15 seconds on the Massive path.

---

## 7. The two implementations

Both are documented in full elsewhere; the contract-relevant differences:

### `SimulatorDataSource`

Correlated geometric Brownian motion, 500 ms tick, in-process. See `MARKET_SIMULATOR.md`.

```python
async def _run_loop(self) -> None:
    while True:
        try:
            if self._sim:
                for ticker, price in self._sim.step().items():
                    self._cache.update(ticker=ticker, price=price)
        except Exception:
            logger.exception("Simulator step failed")
        await asyncio.sleep(self._interval)
```

The `try` wraps the body, not the loop — a bad tick must not kill the stream.

### `MassiveDataSource`

Polls `get_snapshot_all` for all tracked tickers in **one call per cycle**, default interval 15 s.
See `MASSIVE_API.md`.

```python
async def _poll_once(self) -> None:
    if not self._tickers or not self._client:
        return
    try:
        # RESTClient is synchronous — never call it on the event loop.
        snapshots = await asyncio.to_thread(self._fetch_snapshots)
    except Exception as e:
        logger.error("Massive poll failed: %s", e)
        return   # cache keeps last-known prices; retry next interval

    for snap in snapshots:
        price = extract_price(snap)          # last_trade → min → day → prev_day
        if price is None:
            continue
        self._cache.update(snap.ticker, price, extract_timestamp(snap))
```

Two rules the simulator does not need:

1. **`asyncio.to_thread` around every client call.** A 10-second read timeout on the event loop
   would freeze every SSE stream in the process.
2. **A failed poll is not an error condition.** Return, keep the cache, retry. The UI shows slightly
   stale prices instead of going blank.

`add_ticker` on this source only appends to the list — the new ticker appears in the *next* poll's
`tickers=` parameter. There is no immediate fetch, because that would be an extra API call against
a 5/min budget every time the user edits the watchlist.

---

## 8. Testing

The interface is the test seam. `backend/tests/market/`.

**Factory** — patch the environment, assert the type:

```python
def test_factory_selects_simulator_when_key_absent(monkeypatch):
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    assert isinstance(create_market_data_source(PriceCache()), SimulatorDataSource)

@pytest.mark.parametrize("value", ["", "   "])
def test_factory_treats_blank_key_as_unset(monkeypatch, value):
    monkeypatch.setenv("MASSIVE_API_KEY", value)
    assert isinstance(create_market_data_source(PriceCache()), SimulatorDataSource)
```

**Conformance** — run the same suite against both implementations, so a divergence in lifecycle
semantics is caught rather than discovered in production:

```python
@pytest.mark.parametrize("make_source", [make_simulator, make_fake_massive])
async def test_start_seeds_cache_before_returning(make_source):
    cache = PriceCache()
    source = make_source(cache)
    await source.start(["AAPL", "MSFT"])
    assert cache.get_price("AAPL") is not None
    await source.stop()
```

**Massive client** — never hits the network. Feed fabricated snapshot objects to assert:
price-priority fallback across plan tiers, ns→s and ms→s timestamp conversion, missing tickers
skipped rather than crashing the cycle, and an exception in the fetch leaving the cache intact.

**Cache** — concurrent writers from threads, `version` monotonicity, `previous_price` on first write,
`remove` eviction.

---

## 9. Extension points

| Change | Work required |
|---|---|
| WebSocket streaming from Massive | New `MarketDataSource` subclass; factory gains one branch. Cache, SSE, frontend untouched. |
| A second provider | Same — implement the ABC. |
| Multiple users | None at this layer. The cache is already keyed by ticker, not user; the union of all users' tracked tickers is just a larger list. |
| Server-side price history | New consumer reading `cache.get_all()` on a timer. No source changes. |

The interface holds because it describes *subscription lifecycle*, which every conceivable price
source has, rather than *how prices arrive*, which they all do differently.
