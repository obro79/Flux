# CSV replay and comparison

Run from the project root with Python 3.12+ and Pydantic 2. Both commands run locally, without Docker, credentials or network calls.

## Replay a file

```sh
python -m scripts.replay_csv examples/trades.csv --output candles.csv --rejects rejected.csv --grace-seconds 5
```

The [sample](../examples/trades.csv) prints this summary to stderr.

```text
rows=6 accepted=3 duplicate=1 late=1 invalid=1 candles=2
```

In `rejected.csv`, line 3 repeats a trade ID, line 6 arrived after its minute closed and line 7 has a zero price. Six seconds of grace admits line 6. `-` reads stdin. Without output options, candles go to stdout and rejections to stderr.

A completed replay exits 0 even with rejects, so check the summary. A broken header, CSV syntax error, invalid option or file error exits 2. Discard streamed output after a failure. Existing files are never overwritten. Named outputs need a filesystem with hard links.

## Input columns

UTF-8 CSV with a header. Column order is free, names must be unique and extra columns are ignored.

| Column | Format |
| --- | --- |
| `exchange`, `product_id`, `trade_id` | Nonempty, case-sensitive, no whitespace. No colon in exchange or product |
| `time` | ISO 8601 event time with `Z` or an offset |
| `price`, `size` | Positive finite numbers, handled as floating point |
| `side` | `BUY` or `SELL` |
| `received_at` | Optional arrival time, not before `time`. Blank or absent uses `time` |

## Rules that decide the result

- Rows are processed in arrival order, so keep the file that way.
- One clock covers all markets. It is the latest arrival time seen so far. Invalid rows do not move it.
- A minute closes when the clock reaches its end plus the grace period (default 5 seconds, maximum 86400). An arrival exactly at the deadline is late. Without `received_at`, the clock follows event time, so transport delay is not measured.
- The first copy of a trade ID wins, per exchange and product minute. A repeat after the minute closes counts as late.
- Open and close follow event time, with ties broken by trade ID compared as text.
- End of file emits the remaining minutes, including a partial last minute. Empty minutes are omitted.

## Output columns

Candles have `exchange,product_id,timestamp,open,high,low,close,volume,trades,vwap`. The timestamp is the UTC minute start. Rejects have `row,reason,detail,fields`. `row` counts the header as line 1 and `fields` is a JSON array. Treat exports as untrusted data in spreadsheet software.

## Compare with reference candles

This example exits **1** by design. Three candles match, one differs and one is missing.

```sh
python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv
```

With six seconds of grace, both delayed trades are included, all five candles match and it exits 0. See the [worked example](../examples/check/README.md). Choose grace from your data provider's delivery rules.

```sh
python -m scripts.reconcile examples/check/trades.csv examples/check/reference.csv --grace-seconds 6
```

The reference file is a UTF-8 CSV with one row per exchange, product and UTC minute.

```csv
exchange,product_id,timestamp,open,high,low,close,volume,trades,vwap
coinbase,BTC-USD,2026-03-20T12:00:00Z,90000,90012,90000,90012,0.5,3,90006
```

`timestamp` is the minute start, with seconds and an explicit zone. Duplicate keys fail. `trades` and `vwap` are optional per column or cell. Use the same units as the trade file.

By default, numbers match within an absolute 1e-12 or relative 1e-10 tolerance, whichever is larger. So very small values can pass while differing by a large ratio. `--tolerance-bps 1` also allows up to 0.01% of the reference value, for volume as well as prices. `--exact` compares the parsed floating-point numbers with no tolerance, and cannot be combined with `--tolerance-bps`. Trade counts always match exactly.

| Exit | Meaning |
| --- | --- |
| 0 | At least one candle compared, and every key and requested measure matched |
| 1 | A valid comparison found a changed, missing or extra candle |
| 2 | Invalid options, malformed data (even one invalid trade), no accepted trades, no reference candles or a file error |

For exits 0 and 1, the command writes a JSON report to stdout, or to a new file with `--output`. It records the policy, key counts, mismatches and a `quality` block with duplicate and late counts. Those do not fail the check by themselves. Both candle sets are held in memory.

## Browser report

`uv run python -m scripts.replay_report examples/trades.csv -o audit.html` builds a self-contained page and prints its file URL. It embeds up to 50,000 input rows. Its **Use your CSV** button takes trade and reference files up to 16 MiB and 50,000 rows each, with at most 500 trade markets. Files are read locally and nothing is uploaded. Treat the HTML like the data inside it.
