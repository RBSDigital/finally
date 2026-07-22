# Market Simulator — Approach and Code Structure

The default market data source. Runs in-process with no external dependencies, no API key, and no
network. It must look plausible enough that a viewer cannot tell it from a live feed at a glance.

Implemented in `backend/app/market/simulator.py` and `backend/app/market/seed_prices.py`.

---

## 1. What "plausible" requires

A random walk is not enough. Four properties separate a convincing tape from obvious noise:

| Property | Why it matters | Mechanism |
|---|---|---|
| Prices stay positive, move proportionally | A $800 stock should move in dollars, a $50 stock in cents | Geometric Brownian motion |
| Per-ticker personality | TSLA jumping while V crawls is what makes it read as real | Per-ticker volatility and drift |
| Sector co-movement | Independent tickers look like ten unrelated noise generators | Correlated shocks via Cholesky |
| Occasional drama | Pure GBM at 500 ms is visually monotonous | Random shock events |

Everything below serves one of those four.

---

## 2. Geometric Brownian motion

The standard model for equity prices. Over a step `dt`:

```
S(t+dt) = S(t) · exp( (μ − σ²/2)·dt  +  σ·√dt·Z )
```

| Symbol | Meaning |
|---|---|
| `S(t)` | Current price |
| `μ` | Annualised drift (expected return) |
| `σ` | Annualised volatility |
| `dt` | Step size as a fraction of a trading year |
| `Z` | Standard normal draw, correlated across tickers |

Two properties earn it its place:

- **Multiplicative, so the price can never reach zero or go negative.** No clamping, no special cases.
- **`−σ²/2` in the drift is the Itô correction.** Without it, `E[S(t)]` grows faster than `μ` because
  `exp` is convex — prices would drift upward even at `μ = 0`. It is the one term that is easy to
  omit and impossible to spot by eye.

### Choosing `dt`

Parameters are annualised, so `dt` must be a 500 ms tick expressed in trading years:

```
252 trading days × 6.5 hours × 3600 seconds = 5,896,800 seconds/year
dt = 0.5 / 5,896,800 ≈ 8.48e-8
```

```python
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600
DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR
```

Sanity check on the resulting magnitude: for AAPL at $190 with `σ = 0.22`, one standard deviation
per tick is `190 × 0.22 × √8.48e-8 ≈ $0.0122`. Sub-cent to just over a cent — small enough that
prices don't twitch absurdly, large enough that the second decimal visibly changes. Over a minute
(120 ticks) the accumulated move is roughly `$0.0122 × √120 ≈ $0.13`, and over an hour about $1.
That is a realistic intraday trajectory.

Using wall-clock trading years rather than an arbitrary constant means the tick interval and the
volatility figures stay independently meaningful: change the interval to 250 ms and `dt` halves,
and the price series keeps the same statistical character.

---

## 3. Correlation

Ten tickers each drawing independent randomness look like ten unrelated squiggles. Real tech names
move together. The simulator draws **correlated** normals via Cholesky decomposition.

Build a correlation matrix `C` from sector membership, factor it as `C = L·Lᵀ` with `L` lower
triangular, then transform independent draws:

```
z_independent ~ N(0, I)     →     z_correlated = L · z_independent
```

`z_correlated` has covariance `L·Lᵀ = C` — exactly the correlation structure asked for.

```python
z_independent = np.random.standard_normal(n)
z_correlated = self._cholesky @ z_independent
```

### Correlation structure

`seed_prices.py`:

```python
CORRELATION_GROUPS = {
    "tech":    {"AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "NFLX"},
    "finance": {"JPM", "V"},
}

INTRA_TECH_CORR    = 0.6   # tech names move together
INTRA_FINANCE_CORR = 0.5   # banks/payments move together
CROSS_GROUP_CORR   = 0.3   # between sectors, and any unknown ticker
TSLA_CORR          = 0.3   # TSLA does its own thing
```

```python
@staticmethod
def _pairwise_correlation(t1: str, t2: str) -> float:
    tech, finance = CORRELATION_GROUPS["tech"], CORRELATION_GROUPS["finance"]
    if t1 == "TSLA" or t2 == "TSLA":
        return TSLA_CORR              # checked first: TSLA is in tech but overridden
    if t1 in tech and t2 in tech:
        return INTRA_TECH_CORR
    if t1 in finance and t2 in finance:
        return INTRA_FINANCE_CORR
    return CROSS_GROUP_CORR
```

The TSLA check comes **first** and overrides its tech membership — deliberate, since TSLA's real
behaviour is famously idiosyncratic.

### Positive-definiteness

`np.linalg.cholesky` raises `LinAlgError` on a matrix that is not positive definite. This structure
is safe: every off-diagonal is a positive constant drawn from `{0.3, 0.5, 0.6}` with a unit diagonal,
which stays well inside the positive-definite region for any `n` at these magnitudes. The invariant
worth preserving if the values are ever edited is: **all correlations ≥ 0 and comfortably below 1.**
Introducing negative correlations, or a value near 1.0, is what would break the factorisation.

### Rebuild cost

The matrix is rebuilt on every ticker add/remove — `O(n²)` to build plus `O(n³)` to factor. With
`n < 50` that is microseconds, and it happens only on watchlist edits, never in the tick loop.

```python
def _rebuild_cholesky(self) -> None:
    n = len(self._tickers)
    if n <= 1:
        self._cholesky = None          # nothing to correlate
        return
    corr = np.eye(n)
    for i in range(n):
        for j in range(i + 1, n):
            rho = self._pairwise_correlation(self._tickers[i], self._tickers[j])
            corr[i, j] = corr[j, i] = rho
    self._cholesky = np.linalg.cholesky(corr)
```

The `n <= 1` guard matters: `step()` must handle a `None` Cholesky and fall back to the raw
independent draw.

---

## 4. Random events

GBM at these parameters is smooth. Real tape has jumps — earnings leaks, analyst notes, headlines.
Each ticker gets an independent chance per tick of a sudden 2–5% move:

```python
if random.random() < self._event_prob:          # default 0.001
    shock = random.uniform(0.02, 0.05) * random.choice([-1, 1])
    self._prices[ticker] *= 1 + shock
```

Frequency: 0.001 per ticker per tick × 10 tickers × 2 ticks/sec ≈ **one event every 50 seconds**
somewhere on the board. Frequent enough that a viewer sees one within the first minute; rare enough
per ticker (once per ~8 minutes) that it reads as an event rather than a malfunction.

The shock is multiplicative, so it composes with GBM and preserves positivity. It is applied *after*
the diffusion step, and the price then continues from its new level — the jump persists rather than
reverting, which is what a real news shock does.

---

## 5. Seed data

`seed_prices.py` — realistic starting prices and per-ticker parameters:

```python
SEED_PRICES = {
    "AAPL": 190.00, "GOOGL": 175.00, "MSFT": 420.00, "AMZN": 185.00,
    "TSLA": 250.00, "NVDA": 800.00,  "META": 500.00, "JPM": 195.00,
    "V": 280.00,    "NFLX": 600.00,
}

TICKER_PARAMS = {
    "AAPL":  {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT":  {"sigma": 0.20, "mu": 0.05},
    "AMZN":  {"sigma": 0.28, "mu": 0.05},
    "TSLA":  {"sigma": 0.50, "mu": 0.03},   # high volatility
    "NVDA":  {"sigma": 0.40, "mu": 0.08},   # high volatility, strong drift
    "META":  {"sigma": 0.30, "mu": 0.05},
    "JPM":   {"sigma": 0.18, "mu": 0.04},   # low volatility (bank)
    "V":     {"sigma": 0.17, "mu": 0.04},   # low volatility (payments)
    "NFLX":  {"sigma": 0.35, "mu": 0.05},
}

DEFAULT_PARAMS = {"sigma": 0.25, "mu": 0.05}
```

The `σ` spread from 0.17 (V) to 0.50 (TSLA) is the point: a nearly 3× difference in tick magnitude
is immediately legible on screen and is what gives each row its personality.

**Runtime-added tickers** get a random seed price in `$50–$300`, `DEFAULT_PARAMS`, and cross-group
correlation 0.3 — per `PLAN.md` §6. An arbitrary user-typed symbol is therefore never a special case.

```python
def _add_ticker_internal(self, ticker: str) -> None:
    if ticker in self._prices:
        return
    self._tickers.append(ticker)
    self._prices[ticker] = SEED_PRICES.get(ticker, random.uniform(50.0, 300.0))
    self._params[ticker] = TICKER_PARAMS.get(ticker, dict(DEFAULT_PARAMS))
```

`dict(DEFAULT_PARAMS)` copies — without it every unknown ticker would share one mutable params dict.

---

## 6. Code structure

Two classes with a clean split:

| Class | Responsibility | Knows about |
|---|---|---|
| `GBMSimulator` | The maths. Pure, synchronous, no I/O. | Prices, params, correlation |
| `SimulatorDataSource` | The lifecycle. Async task, writes to cache. | `PriceCache`, asyncio |

`GBMSimulator` has no `async`, no cache reference, and no clock. It is a state machine advanced by
calling `step()`. That makes the statistics testable in a tight synchronous loop over a million
steps, with no event loop and no timing.

### `GBMSimulator`

```python
class GBMSimulator:
    def __init__(self, tickers: list[str],
                 dt: float = DEFAULT_DT,
                 event_probability: float = 0.001) -> None: ...

    def step(self) -> dict[str, float]:      # advance one tick, return new prices
    def add_ticker(self, ticker: str) -> None
    def remove_ticker(self, ticker: str) -> None
    def get_price(self, ticker: str) -> float | None
    def get_tickers(self) -> list[str]
```

State: `_tickers` (ordered, indexes into the Cholesky matrix), `_prices`, `_params`, `_cholesky`.

The ordering of `_tickers` is load-bearing — index `i` in the list must be index `i` in the matrix.
Add and remove both mutate the list and immediately rebuild, so they can never drift apart.

```python
def step(self) -> dict[str, float]:
    """Advance all tickers one tick. Hot path — called every 500ms."""
    n = len(self._tickers)
    if n == 0:
        return {}

    z = np.random.standard_normal(n)
    if self._cholesky is not None:
        z = self._cholesky @ z

    result = {}
    for i, ticker in enumerate(self._tickers):
        mu, sigma = self._params[ticker]["mu"], self._params[ticker]["sigma"]

        drift = (mu - 0.5 * sigma ** 2) * self._dt
        diffusion = sigma * math.sqrt(self._dt) * z[i]
        self._prices[ticker] *= math.exp(drift + diffusion)

        if random.random() < self._event_prob:
            self._prices[ticker] *= 1 + random.uniform(0.02, 0.05) * random.choice([-1, 1])

        result[ticker] = round(self._prices[ticker], 2)
    return result
```

Note that `_prices` holds **full precision** and only the returned value is rounded. Rounding the
stored state would inject a systematic bias that compounds over thousands of ticks.

### `SimulatorDataSource`

Implements `MarketDataSource` (see `MARKET_INTERFACE.md`).

```python
class SimulatorDataSource(MarketDataSource):
    def __init__(self, price_cache, update_interval=0.5, event_probability=0.001): ...

    async def start(self, tickers: list[str]) -> None:
        self._sim = GBMSimulator(tickers=tickers, event_probability=self._event_prob)
        for ticker in tickers:                      # seed the cache before returning
            price = self._sim.get_price(ticker)
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
        self._task = asyncio.create_task(self._run_loop(), name="simulator-loop")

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

Three details that matter:

- **The cache is seeded in `start()` before the task spawns**, so the first SSE frame has prices
  instead of an empty object.
- **`try` is inside the loop, wrapping the body.** A single bad step logs and continues; it does
  not terminate the stream for the life of the process.
- **`add_ticker` seeds the cache immediately** rather than waiting up to 500 ms, so a newly watched
  ticker renders with a price on the first render rather than a dash.

```python
async def add_ticker(self, ticker: str) -> None:
    if self._sim:
        self._sim.add_ticker(ticker)
        price = self._sim.get_price(ticker)
        if price is not None:
            self._cache.update(ticker=ticker, price=price)
```

### Interval and drift

`asyncio.sleep(0.5)` after the work means the true period is `0.5 + step_time`. With ten tickers
`step()` is tens of microseconds, so drift is negligible and unbounded accumulation is impossible —
each iteration re-sleeps from where it is rather than targeting an absolute schedule. A fixed-rate
scheduler would be more correct and is not worth the complexity for a visual simulation.

---

## 7. Testing

`backend/tests/market/test_simulator.py`, `test_simulator_source.py`.

**Statistical** — run `step()` many times synchronously and check the distribution rather than
individual values:

```python
def test_log_returns_match_target_volatility():
    sim = GBMSimulator(["AAPL"], event_probability=0.0)   # events off: they are not GBM
    prices = [190.0]
    for _ in range(100_000):
        prices.append(sim.step()["AAPL"])

    log_returns = np.diff(np.log(prices))
    realised = log_returns.std() / math.sqrt(sim._dt)
    assert 0.20 < realised < 0.24          # target sigma 0.22, generous band
```

Disabling events for statistical tests is essential — a 2–5% jump is an enormous outlier next to a
0.006% tick and would swamp any variance estimate.

**Correlation** — two tech names should co-move measurably more than a tech/finance pair:

```python
def test_tech_pair_correlates_more_than_cross_sector():
    sim = GBMSimulator(["AAPL", "MSFT", "JPM"], event_probability=0.0)
    series = {t: [] for t in ("AAPL", "MSFT", "JPM")}
    for _ in range(50_000):
        for t, p in sim.step().items():
            series[t].append(p)

    r = {t: np.diff(np.log(series[t])) for t in series}
    assert np.corrcoef(r["AAPL"], r["MSFT"])[0, 1] > np.corrcoef(r["AAPL"], r["JPM"])[0, 1]
```

**Invariants** — cheap and catch the dangerous regressions:

- Prices stay strictly positive over 10⁶ steps.
- `step()` returns exactly the tracked ticker set, no more, no less.
- `add_ticker` / `remove_ticker` keep `len(_tickers)` and the Cholesky dimension in agreement.
- `remove_ticker` on an untracked symbol is a no-op, not a `KeyError`.
- A single ticker (`_cholesky is None`) still steps correctly.
- Known seeds are used verbatim; unknown ones land in `[50, 300]`.

**Lifecycle** — `start()` populates the cache before returning; `stop()` cancels the task and is safe
to call twice; a raising `step()` does not kill `_run_loop`.

**Determinism** — seed `random.seed(...)` and `np.random.seed(...)` for reproducible runs. Note both
generators are used: `numpy` for the normal draws, stdlib `random` for events and seed prices.

---

## 8. Deliberate omissions

| Not simulated | Why |
|---|---|
| Market hours / weekends | Prices must move whenever the app is open, including 2am on a Sunday |
| Bid/ask spread | Market orders fill instantly at the last price; no book exists |
| Volume | Nothing in the UI displays it |
| Mean reversion, jumps-with-recovery | GBM plus shocks is already past the point of visual distinguishability |
| Sector-wide shocks | Correlated diffusion already produces co-movement; per-ticker events are enough drama |
| Overnight gaps | No concept of a session boundary |

The simulator's job is to be indistinguishable from real data **on screen, over a demo**. Every
addition beyond that is cost without visible return.
