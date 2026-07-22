# Massive API — Reference for FinAlly

Massive is the market-data provider formerly known as **Polygon.io** (rebranded 30 October 2025).
The APIs, keys, and response shapes are unchanged; only the brand, the default base URL, and the
Python package name moved. Old `polygon.io` endpoints continue to work in parallel.

This document covers only what FinAlly needs: **fetching current and end-of-day prices for many
tickers at once**.

---

## 1. Access

| Item | Value |
|---|---|
| Python package | `massive` (PyPI), pinned at `2.2.0` in `backend/uv.lock` |
| Install | `uv add massive` |
| REST base URL | `https://api.massive.com` (client default) |
| Auth | `Authorization: Bearer <API_KEY>` header |
| Env var | `MASSIVE_API_KEY` — the client reads this automatically if no `api_key` is passed |
| Docs | <https://massive.com/docs/rest/stocks/overview> |
| Source | <https://github.com/massive-com/client-python> |

```bash
uv add massive
```

```python
from massive import RESTClient

client = RESTClient()                    # reads MASSIVE_API_KEY from the environment
client = RESTClient(api_key="abc123")    # or pass it explicitly
```

`RESTClient.__init__` defaults:

```python
RESTClient(
    api_key=os.getenv("MASSIVE_API_KEY"),
    connect_timeout=10.0,
    read_timeout=10.0,
    num_pools=10,
    retries=3,                  # urllib3 Retry, backoff_factor=0.1
    base="https://api.massive.com",
    pagination=True,
    verbose=False,
    trace=False,
)
```

The retry strategy already covers `413, 429, 499, 500, 502, 503, 504`, so a transient rate-limit
or gateway blip is retried inside the client before it surfaces as an exception.

**The client is synchronous** (`requests`/`urllib3` under the hood). There is no async REST client.
In an asyncio app every call must go through `asyncio.to_thread(...)` or it will block the event loop.

---

## 2. Plans and rate limits

| Plan | Price | Calls/min | Data recency | Trade-level data |
|---|---|---|---|---|
| Stocks Basic | Free | **5** | End of day | No |
| Stocks Starter | $29/mo | Unlimited | 15-min delayed | No |
| Stocks Developer | $79/mo | Unlimited | 15-min delayed | Yes |
| Stocks Advanced | $199/mo | Unlimited | Real-time | Yes |

Implications for FinAlly:

- On the **free tier**, 5 calls/min means a **15-second poll interval** at most (4 calls/min leaves
  headroom). This is the default in `MassiveDataSource`.
- On the free tier the snapshot's `last_trade` / `last_quote` blocks may be **absent**, because
  trade-level data is not included. Price must fall back to a bar close (see §5).
- On paid tiers, polling every 2–5 seconds is fine; calls are unmetered.

---

## 3. Choosing an endpoint

FinAlly needs *one call that returns the latest price for N tickers*. Three candidates:

| Endpoint | Method | Multi-ticker | Best for |
|---|---|---|---|
| `/v2/snapshot/locale/us/markets/stocks/tickers` | `get_snapshot_all` | Yes, comma list | **Live polling — the one we use** |
| `/v3/snapshot` | `list_universal_snapshots` | Yes, up to 250 via `ticker.any_of` | Mixed asset classes, per-ticker errors |
| `/v2/aggs/grouped/locale/us/market/stocks/{date}` | `get_grouped_daily_aggs` | Entire market | **End-of-day closes for everything in one call** |

Rule of thumb: **snapshots for "now", grouped daily for "yesterday's close"**.

---

## 4. Full market snapshot (live prices, multi-ticker)

`GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,NVDA`

Query parameters:

| Param | Type | Notes |
|---|---|---|
| `tickers` | array | Case-insensitive comma-separated list. Omit to get every ticker. |
| `include_otc` | bool | Default `false`. |

Client signature:

```python
get_snapshot_all(
    market_type,           # SnapshotMarketType.STOCKS
    tickers=None,          # list[str]
    params=None,
    raw=False,
    include_otc=None,
    options=None,
) -> list[TickerSnapshot]
```

### Example

```python
from massive import RESTClient
from massive.rest.models import SnapshotMarketType

client = RESTClient()

snapshots = client.get_snapshot_all(
    market_type=SnapshotMarketType.STOCKS,
    tickers=["AAPL", "GOOGL", "MSFT", "NVDA"],
)

for snap in snapshots:
    print(snap.ticker, snap.last_trade.price, snap.todays_change_percent)
```

### `TickerSnapshot` fields

| Field | Type | Meaning |
|---|---|---|
| `ticker` | `str` | Symbol |
| `day` | `Agg` | Today's daily bar so far |
| `min` | `MinuteSnapshot` | Most recent minute bar |
| `prev_day` | `Agg` | Previous trading day's bar |
| `last_trade` | `LastTrade` | Most recent trade — **requires a trades-enabled plan** |
| `last_quote` | `LastQuote` | Most recent NBBO quote — plan-gated |
| `todays_change` | `float` | Absolute change vs. previous close |
| `todays_change_percent` | `float` | Percent change vs. previous close |
| `updated` | `int` | Last update, Unix **nanoseconds** |
| `fair_market_value` | `float` | Business plans only |

Nested shapes:

```
Agg            → open, high, low, close, volume, vwap, timestamp, transactions, otc
MinuteSnapshot → open, high, low, close, volume, vwap, accumulated_volume,
                 timestamp, transactions, otc
LastTrade      → ticker, price, size, exchange, conditions, id,
                 sip_timestamp, participant_timestamp, trf_timestamp, ...
```

### Timestamp units — a real trap

Units are **not consistent** across the response:

| Field | Unit |
|---|---|
| `Agg.timestamp` (`day`, `prev_day`) | Unix **milliseconds** |
| `MinuteSnapshot.timestamp` | Unix **milliseconds** |
| `LastTrade.sip_timestamp` | Unix **nanoseconds** |
| `TickerSnapshot.updated` | Unix **nanoseconds** |

Normalise everything to float seconds at the client boundary, never downstream. Guessing wrong
by 10^6 produces timestamps in the year 1970 or 55000 with no error raised.

### Raw JSON (for reference)

```json
{
  "status": "OK",
  "count": 1,
  "tickers": [
    {
      "ticker": "AAPL",
      "todaysChange": 1.42,
      "todaysChangePerc": 0.75,
      "updated": 1761849600000000000,
      "day":     {"o": 189.1, "h": 191.4, "l": 188.7, "c": 190.5, "v": 41230000, "vw": 190.2},
      "min":     {"o": 190.4, "h": 190.6, "l": 190.3, "c": 190.5, "v": 12400,
                  "vw": 190.45, "t": 1761849600000},
      "prevDay": {"o": 187.9, "h": 189.9, "l": 187.5, "c": 189.1, "v": 39800000, "vw": 188.8},
      "lastTrade": {"p": 190.52, "s": 100, "t": 1761849599876543210, "x": 4}
    }
  ]
}
```

---

## 5. Price extraction with graceful degradation

`last_trade` is absent on Basic and Starter plans. A client that reads `snap.last_trade.price`
unconditionally raises `AttributeError` on every ticker and the poll yields nothing.

Resolve price in priority order, most-live first:

```python
def extract_price(snap) -> float | None:
    """Best available price for a snapshot, across all plan tiers."""
    if snap.last_trade and snap.last_trade.price:
        return snap.last_trade.price          # real-time (Developer/Advanced)
    if snap.min and snap.min.close:
        return snap.min.close                 # most recent minute bar
    if snap.day and snap.day.close:
        return snap.day.close                 # today's running close
    if snap.prev_day and snap.prev_day.close:
        return snap.prev_day.close            # end-of-day fallback (Basic)
    return None
```

The matching timestamp:

```python
def extract_timestamp(snap) -> float:
    """Unix seconds. Handles the ns/ms unit split described above."""
    if snap.last_trade and snap.last_trade.sip_timestamp:
        return snap.last_trade.sip_timestamp / 1_000_000_000
    if snap.min and snap.min.timestamp:
        return snap.min.timestamp / 1_000
    return time.time()
```

---

## 6. Unified snapshot (`/v3/snapshot`)

Newer endpoint; useful mainly because it reports **per-ticker errors** instead of silently omitting
a bad symbol.

```python
for snap in client.list_universal_snapshots(
    type="stocks",
    ticker_any_of=["AAPL", "MSFT", "NOTAREALTICKER"],
    limit=250,
):
    if snap.error:
        print(snap.ticker, "failed:", snap.message)
    else:
        print(snap.ticker, snap.session.close, snap.market_status)
```

- `ticker.any_of` accepts **up to 250 tickers**.
- Requires Starter or above; real-time requires Advanced.
- Fields: `ticker, type, name, market_status, session, last_quote, last_trade, last_minute,
  fair_market_value, error, message, last_updated`.

FinAlly does not use this — `get_snapshot_all` works on every tier including free — but it is the
right upgrade path if per-ticker validation of user-added symbols becomes a requirement.

---

## 7. End-of-day prices

### Whole market, one call

`GET /v2/aggs/grouped/locale/us/market/stocks/{date}`

Returns the daily OHLCV bar for **every** US stock on the given date. One call, no per-ticker cost —
the cheapest way to get closes for an arbitrary set of tickers on the free tier.

```python
from datetime import date

bars = client.get_grouped_daily_aggs(date="2026-07-21", adjusted=True)
closes = {bar.ticker: bar.close for bar in bars}

watchlist = ["AAPL", "GOOGL", "MSFT"]
for t in watchlist:
    print(t, closes.get(t))
```

`GroupedDailyAgg` fields: `ticker, open, high, low, close, volume, vwap, timestamp,
transactions, otc`.

Raw response uses short keys: `T` (ticker), `o`, `h`, `l`, `c`, `v`, `vw`, `t` (ms), `n` (trades).

Caveats:

- The date must be a **trading day**. Weekends and holidays return `resultsCount: 0`.
- `adjusted=true` (default) applies split adjustment.
- Included on all plans, Basic through Advanced.

### Single ticker previous close

```python
prev = client.get_previous_close_agg(ticker="AAPL", adjusted=True)
print(prev.close, prev.volume)
```

`PreviousCloseAgg` fields: `ticker, open, high, low, close, volume, vwap, timestamp`.

One call per ticker — on a 5 calls/min budget this exhausts the quota at 5 tickers. Prefer
`get_grouped_daily_aggs` for anything multi-ticker.

### Historical bars for one ticker

```python
bars = list(client.list_aggs(
    ticker="AAPL",
    multiplier=1,
    timespan="day",          # second|minute|hour|day|week|month|quarter|year
    from_="2026-01-01",
    to="2026-07-21",
    limit=50000,
))
```

`list_aggs` auto-paginates (`pagination=True` by default); `limit` is page size, not a total cap.
`get_aggs` is the non-iterator variant. FinAlly does not use these — the app has no server-side
price history — but they are the path if a real historical chart is ever added.

---

## 8. Error handling

| Status | Cause | Response |
|---|---|---|
| 401 | Missing or invalid key | Fatal — log loudly, do not retry in a loop |
| 403 | Endpoint not on your plan | Fatal for that endpoint — fall back to a lower-tier field |
| 429 | Rate limit exceeded | Client retries automatically; then back off the poll interval |
| 5xx | Provider issue | Client retries automatically; keep serving the last cached price |

The polling loop must never die on an exception. Log, keep the previous cache contents, and try
again on the next tick — a stale price is far better than a blank UI.

```python
try:
    snapshots = await asyncio.to_thread(self._fetch_snapshots)
except Exception as e:
    logger.error("Massive poll failed: %s", e)
    return   # cache keeps its last-known values; retry next interval
```

Note also that `get_snapshot_all` **silently omits** unknown tickers rather than erroring, and omits
tickers with no trading activity that session. Always iterate the response rather than zipping it
against the request list.

---

## 9. WebSockets — considered and rejected

`massive` ships a `WebSocketClient` for true streaming:

```python
from massive import WebSocketClient
from massive.websocket.models import WebSocketMessage

ws = WebSocketClient(subscriptions=["T.AAPL", "T.MSFT"])
ws.run(lambda msgs: [print(m) for m in msgs])
```

FinAlly polls REST instead, deliberately:

- WebSocket streaming requires a **paid plan**; REST snapshots work on the free tier.
- Polling gives an identical shape to the simulator's fixed-cadence tick loop, so both sources
  drive the same `PriceCache` with no branching downstream.
- Reconnect, resubscribe, and backpressure handling are entirely avoided.

The `MarketDataSource` interface (see `MARKET_INTERFACE.md`) does not leak the polling assumption,
so a WebSocket-backed implementation could be added later without touching the cache, the SSE
endpoint, or the frontend.

---

## Sources

- [Polygon.io is Now Massive](https://massive.com/blog/polygon-is-now-massive)
- [Stocks REST API Overview](https://massive.com/docs/rest/stocks/overview)
- [Full Market Snapshot](https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot)
- [Unified Snapshot](https://massive.com/docs/rest/stocks/snapshots/unified-snapshot)
- [Daily Market Summary (grouped daily)](https://massive.com/docs/rest/stocks/aggregates/daily-market-summary)
- [Pricing](https://massive.com/pricing)
- [massive-com/client-python](https://github.com/massive-com/client-python)
