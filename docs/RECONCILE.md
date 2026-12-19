# Compare one-minute candles

Use this command to check whether an independent candle export agrees with the trades Flux accepted. Run it locally from the repository root with Python 3.12+ and the project dependencies installed.

```sh
python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv
```

This example intentionally exits **1**. Three candles match. At 12:00 UTC, the Coinbase BTC candle differs in high, close, volume, trades and VWAP. The Kraken ETH candle is missing. Both delayed arrivals hit the five-second cutoff or arrived later. To include both trades and see all five candles match, run the following command.

```sh
python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv --grace-seconds 6
```

Changing the grace period changes which trades qualify. Choose it according to the data provider's delivery rules before using the comparison in CI.

## Inputs

Supply a [trade CSV](CSV.md) in arrival order and a UTF-8 reference CSV with one row per exchange, product and UTC minute. For example, a reference file can contain these lines.

```csv
exchange,product_id,timestamp,open,high,low,close,volume,trades,vwap
coinbase,BTC-USD,2026-03-20T12:00:00Z,90000,90012,90000,90012,0.5,3,90006
```

- Use the minute **start**, with seconds and an explicit zone. Both `2026-03-20T12:00:00Z` and `2026-03-20 13:00:00+01:00` denote the same key. Duplicate keys fail, even across offsets. Nonzero fractional seconds fail.
- Match exchange and product names exactly, including case. Whitespace inside names, NUL and colons are invalid.
- OHLC, volume and VWAP must be finite and positive. Use the same price and volume units as the trade file. Omit empty minutes. The command checks formatting and compares values without inferring whether a provider's prices are internally consistent.
- `trades` and `vwap` are optional. A missing column or blank cell skips that measure for that row. A supplied trade count must contain decimal digits and be between 1 and 9,007,199,254,740,991. Extra columns are ignored. Column names must be unique.

## Choosing a numeric policy

A volume of `1e-13` and a reference volume of `1e-12` differ by a factor of ten. Their absolute difference is only `9e-13`, so the default floating-point allowance accepts the pair even at 0 bps. The browser lists unequal fields that fall within tolerance under the selected candle.

To flag every unequal parsed value, select **Exact** and press **Compare**, or use the CLI flag below.

```sh
python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv --grace-seconds 6 --exact
```

Both implementations compare the numbers after conversion to binary floating point. For example, `1.00` and `1e0` are equal. Distinct input decimals can round to the same number, and a change in summation order can affect the last bit of a VWAP. Exact mode is useful for checking deterministic replays. Use the default allowances when reconciling independently computed vendor values. The CLI accepts either `--exact` or `--tolerance-bps`. Exports describe the last completed comparison even while controls contain pending edits.

## Browser workflow

Open the [portable demo](../README.md#try-it-in-one-minute) and choose **Use your CSV**. Drop in the trades and the reference file. Both files stay in this browser session. The demo supports UTF-8 files up to 16 MiB and 50,000 rows each and at most 500 trade markets. To test the workflow first, **Compare → Try the two-file example** loads the [small fixture](../examples/check/README.md).

The chart interval only changes the view in Replay. Compare checks the full set of one-minute keys across every market. Without a reference file, choose two grace windows. The strip groups adjacent keys on large comparisons and links to the first difference in each group. Use the filter buttons and paginated list to inspect individual keys. A positive difference means the replay value was higher. The detail view links to a late or repeated trade if present. It can identify a candidate cause but cannot establish how another vendor built its candle.

The browser lets you inspect malformed trade rows separately and export a rejection CSV. It flags invalid rows and ID conflicts even if every candle matches. The CLI below rejects malformed inputs for automated checks. The proposed grace window comes from first arrivals on this tape and a strict cutoff at the end of each minute plus grace. A longer grace period can delay publication and does not guarantee agreement with a reference.

## CI behavior

| Exit | Meaning |
| --- | --- |
| 0 | At least one candle compared and every key and requested measure matched |
| 1 | A valid comparison found at least one changed, missing or extra candle |
| 2 | Invalid options, malformed data, no accepted trades, no reference candles or a file error. Read stderr |

The command writes JSON to stdout for exits 0 and 1. Use `--output fresh.json` for a new report file instead. Existing paths are never overwritten. The file is staged in the destination directory and published with a hard link. Both inputs must pass validation. Even one invalid trade fails the check. Duplicates and late arrivals follow the replay rules and appear in `quality` alongside row, accepted, invalid and candle counts. Check those counts separately if your pipeline forbids duplicate or late arrivals.

The report records the selected grace period, numeric tolerance in `tolerance_bps` and the `exact` flag. `counts` summarizes all keys. `differences` contains only mismatches, ordered by UTC minute, exchange and product. Each row includes its key, status, `actual` Flux candle, `reference` candle and changed `fields`. A missing candle has a null actual. An extra candle has a null reference. Both have empty field lists. Timestamps use UTC milliseconds ending in `.000Z`.

By default, floating values match within the larger of an absolute 1e-12 or relative 1e-10 tolerance. Use `--tolerance-bps 1` to also allow deviations up to 0.01% of the reference value, including the boundary. This applies to volume as well as prices. Trade counts always match exactly. The command holds both candle sets and differences in memory. For a streaming export without comparison, use [replay_csv](CSV.md).
