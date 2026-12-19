# Price chart

[Compare 90 days of BTC closes](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=1440&range=2160&studies=ema,volume,spread) · [Inspect ETH with EMA, Bollinger bands and RSI](https://flux-markets.vercel.app/?asset=ETH&venue=kraken&minutes=5&style=heikin&studies=ema,bands,volume,rsi&ema=9&scale=percent)

Press **/** to choose an asset. Pick an exchange in **Exchanges** and select 1m, 5m, 15m, 1h or 1D. Choose **1D** for daily candles and ranges from two weeks to 240 days. Each candle covers one UTC interval on that exchange. Prices are USD per unit. Volume is in the base asset, such as BTC.

Each venue supplies daily history directly. The adapters request 86,400 seconds from [Coinbase](https://docs.cdp.coinbase.com/api-reference/exchange-api/rest-api/products/get-product-candles) and [Bitstamp](https://www.bitstamp.net/api/), 1,440 minutes from [Kraken](https://docs.kraken.com/api-reference/market-data/get-ohlc-data) and 1D from [Bitfinex](https://docs.bitfinex.com/reference/rest-public-candles). A daily bar must start at midnight UTC.

## Inspect and draw

- Point at a candle or tap it. Drag horizontally to pan. With the chart focused, use ← and → to inspect candles, Home for the earliest loaded candle and End for the latest.
- Zoom with **+** and **−** or hold Shift and scroll around the pointer. Double-click to reset. In **Chart settings and downloads**, **Percent** measures change from the first visible raw close, so panning can change the reference. **Log** gives equal percentage moves equal vertical distance.
- Right-click a candle, press Enter or Shift+F10, or tap a candle and open **•••**. Start replay there, mark its closing price or start VWAP from that bar. These actions use the raw candle.
- On phones, tap the pen for **Drawing tools**. Place one point for a horizontal line or two for a trend line, zone, retracement or measurement. The magnet snaps to displayed candle prices. Drag a drawing to edit it. Select it and press Delete to remove it.
- With a keyboard, Tab to a drawing tool and press Enter. Use ← and → to move between candles and ↑ and ↓ to adjust the price. With the magnet on, vertical arrows step through the candle’s open, high, low and close in price order. Press Enter to place each point or Escape to cancel.
- Flux keeps up to 100 completed drawings per exchange and asset in local browser storage when available. Drawings stay aligned across intervals. Undo and redo history lasts for the session. Clearing drawings also clears that history.

## Compare exchanges

Select **Spread** to compare each other exchange’s close with the selected exchange. The [calculation](../web/chart-spread.mjs) is `10,000 × (other close − selected close) / selected close` in basis points. A positive value means the other exchange closed higher. Missing or partial candles leave gaps.

While **Spread** is active, open the candle menu to see peer closes in USD and their differences in basis points. A dash means a valid pair of closes is unavailable. Matching timestamps identify the same UTC interval. The last trades can occur at different instants. The difference excludes fees and available depth. Use [Router](TERMINAL.md#compare-all-four-exchanges) to simulate a fill.

## Replay a drawdown

Choose **Range stats** beside the time ranges or in chart settings. It takes a snapshot of the candles on screen. Change the range or zoom, then open it again to analyze a different period.

The return compares the first open with the final close. The drawdown trace shows how far each observed close fell below its highest preceding close in this range. **Max drawdown** is the deepest fall. Recovery is the first later close back at or above that peak. Choose **Replay from peak** to step through the decline. A replay in progress only contributes the candles already revealed.

All figures use raw prices, including on a Heikin-Ashi chart. Gaps stay blank. Partial bars and the open candle can affect results. Peak, trough and recovery use UTC candle start times. An individual trade can occur anywhere in that interval.

## Read the studies

**Indicators** lets you combine overlays and choose one lower pane. Edit a period and press Enter. The [calculations](../web/chart-studies.mjs) use the original loaded candles, including bars before the visible range. Periods count observed bars and skip gaps.

| Study | Default calculation |
| --- | --- |
| EMA / SMA | EMA starts at the first close and weights each new close by `2 / (n + 1)`, with n = 12. SMA averages 20 closes. |
| Bollinger bands | Mean of 20 closes ± twice their population standard deviation. |
| VWAP | Cumulative volume-weighted mean of `(high + low + close) / 3` from the first loaded bar or a selected anchor. Zero-volume bars contribute no weight. |
| RSI | Wilder averages of gains and losses over 14 changes. `100 − 100 / (1 + gain / loss)`. Zero average loss gives 100, even on a flat window. |
| MACD | 12-bar EMA minus 26-bar EMA. The signal is its 9-bar EMA. Histogram equals MACD minus signal, in USD. |
| ATR | Wilder average over 14 bars of `max(high, previous close) − min(low, previous close)`, in USD. The first bar uses its own close. |

Wilder averages and MACD averages start with a full-window mean. Wilder gives each subsequent observation weight `1 / n`.

**AVWAP** starts on the exact UTC candle you chose. Before that candle or if history no longer contains it, the value is blank. Under **Indicators**, choose **All bars** to return to cumulative VWAP. Changing the exchange, asset or interval clears the anchor. Shared links preserve a chosen anchor and range. The range rolls forward with new data.

**Heikin-Ashi** marks the readout **HA**. Its synthetic close averages the raw open, high, low and close. Its open averages the previous HA open and close, starting with the first raw open and close. High and low extend the raw range to include both synthetic values.

## Replay and export

**Bar replay** freezes the loaded candles while the ticker, book and tape continue updating. A panned chart starts at its rightmost candle. Otherwise the toolbar starts about 70% through the data. The playhead hides later bars and drawings with future anchors. Enable **Spread** and let the other venues load before starting a four-exchange replay. With the replay slider focused, use ← and → to step, Home and End to seek, and Space to play or pause. **Exit replay** resumes chart updates. Shared links open current data with your chart settings. They omit drawings and playback position.

Under **Chart settings and downloads**, choose **Save image** for PNG or **Visible candles** for [CSV](../web/chart-export.mjs). CSV preserves raw OHLCV, UTC timestamps, market, interval, style, replay and partial flags. HA prices and enabled studies have separate columns. An anchored VWAP column includes its start in Unix milliseconds. Unavailable values are blank.

Public snapshots and trades may be delayed. The current candle can change. **Partial candle · history gap** means retained trades cannot fully reconstruct a candle after a snapshot. Volume and extremes may be incomplete, and studies can inherit that uncertainty.

## How a replay stays consistent

```mermaid
flowchart TD
    H[Exchange history] --> A[Check market, interval and UTC alignment]
    S[Live trades] --> B[Deduplicate by trade identity]
    A --> C[Merge only trades after the snapshot cutoff]
    B --> C
    C --> D[Raw candles per exchange]
    D --> E[Live chart]
    E -->|Enter replay| F[Freeze the displayed series and peer histories]
    F --> G[Keep only timestamps through the playhead]
    G --> I[Indicators, venue spreads and visible range stats]
    E --> I
    I --> J[Readout, drawings and CSV]
    B --> K[Live tape]
```

The [history cache](../web/market-data.mjs) shares a request between the chart, watchlist and comparison pane when they need the same series. The [trade store](../web/live-store.mjs) merges newer trades and marks incomplete bars. Opening a candle menu holds that observation, even if its live price changes before you start [replay](../web/chart-replay.mjs). The [rollover test](../tests/browser/terminal-chart-rollover.cjs) checks the exported close and the selection after the minute changes.

## Verify daily history

The [December 18 check](results/chart-history.json) returned 240 UTC daily bars for each of 12 pairs at four exchanges, totaling 11,520 bars with no missing intervals in that sample. The file records counts and timestamps. Future responses can differ. To repeat the live check, start the [local preview](TERMINAL.md#build-and-test) and run the [read-only check](../scripts/verify_chart_history.mjs) with its loopback URL.

```sh
node scripts/verify_chart_history.mjs http://127.0.0.1:4173
```
