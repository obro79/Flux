# Audit a trade export

Run from the project root with Python 3.12+ and Pydantic 2 installed. The replay runs locally without Docker, credentials, or network calls.

```sh
python -m scripts.replay_csv examples/trades.csv --output candles.csv --rejects rejected.csv --grace-seconds 5
```

The [sample](../examples/trades.csv) prints this summary to stderr.

```text
rows=6 accepted=3 duplicate=1 late=1 invalid=1 candles=2
```

Open `candles.csv`. The first minute opens at 99 and closes at 102 even though the 99 trade arrived later. Two units at 102 and one at 99 give a volume-weighted average price of 101. In `rejected.csv`, line 3 repeats a trade, line 6 misses the cutoff and line 7 has a zero price. Try a six-second grace period with new output paths to include line 6.

For pipelines, use `-` as input. Without output options, candles go to stdout and individual rejection explanations go to stderr.

```sh
python -m scripts.replay_csv - --grace-seconds 6 < examples/trades.csv
```

## Prepare your file

Use UTF-8 comma-separated CSV with a header. Column order is flexible. Extra columns are ignored during aggregation. Names must be unique. Values are trimmed.

| Column | Format |
| --- | --- |
| exchange, product_id, trade_id | Nonempty case-sensitive strings without whitespace. Exchange and product cannot include a colon. IDs keep leading zeros. |
| time | ISO 8601 event timestamp with Z or an explicit offset, e.g. 2026-01-01T12:00:42Z. |
| price, size | Positive finite numbers. Calculations use floating point. |
| side | BUY or SELL |
| received_at | Optional arrival timestamp in the same format, at or after time. Blank or absent uses time. |

Keep records in arrival order. Before each valid row, the replay advances a single clock across all markets to the greatest arrival timestamp seen so far. An invalid row leaves the clock unchanged. A minute closes when the clock reaches its end plus the grace period (0–86400 seconds). With five seconds of grace, a 12:00 trade received at 12:01:05 is late, even on the first row. Without arrival timestamps the clock tracks the greatest event time, so actual transport delays cannot be measured.

Each open minute keeps the first occurrence of each trade ID per exchange and product. Repeats after closure count as late. Event time determines open and close, with trade ID sorted as text to break ties. Replay streams records and keeps IDs only for open buckets. Memory grows with unique trades in that window. End of file emits any remaining minutes, including the final partial minute. Empty minutes are omitted.

## Read the results

Candle columns are `exchange,product_id,timestamp,open,high,low,close,volume,trades,vwap`. The timestamp is the UTC minute start. Reject columns are `row,reason,detail,fields`. Row is the physical ending line, counting the header as line 1. Fields contains the original parsed values as a JSON array, including extra columns. Treat exports as untrusted data when importing into spreadsheet software.

A completed replay exits 0 even with rejections. Check the summary or rejects file for quality gates. A broken header, CSV syntax error, invalid option or file error exits 2. Discard streamed output after failure. Named files are staged beside their destination and published individually via hard links, so existing files are never overwritten. Use a local filesystem that supports hard links.

## Inspect a replay in a browser

Open the portable report and choose **Use your CSV**. Drop a trade file and, optionally, [one-minute reference candles](RECONCILE.md). You can change the grace period, inspect mismatched fields and jump to the relevant trade. **Restore original report** discards the imported session. The report loads files locally in memory. Closing the tab drops changes, so download the comparison JSON or exported candles first.

The browser accepts up to 16 MiB per file, 50,000 rows, 256 columns, 1.5 million cells, 128 Ki characters per field and 500 imported trade markets. Use standard decimal numbers and ISO calendar dates with seconds, a Z or numeric offset, and optional fractional seconds. The browser rejects uncommon spellings such as Python numeric underscores and ISO week dates. CSV exports prefix formula-like text with an apostrophe for spreadsheet safety. Browser comparison lets you investigate malformed trade rows, while the CI command fails on them.

**Compare** uses the whole tape and defaults to a second grace window. Each colored segment links to a minute or the first difference in its time range. Lag measures arrival minus event time, including repeats and rows with inferred zero lag when no arrival was supplied. The suggested grace is the smallest whole-second window that includes every first occurrence on this tape. A trade exactly at the deadline is already late. The suggestion describes the observed export and cannot predict future delays.

To generate a portable report with the data embedded from the start, run

```sh
uv run python -m scripts.replay_report examples/trades.csv -o audit.html
```

Open the printed file URL. Select a market and use the timeline or arrow keys to inspect the tape. Select **Next rejection** for the next skipped row. Chart bars show the latest minutes with accepted trades at the selected point. Empty minutes are omitted. Hover for prices, or click a bar to rewind to its last included trade. **Export candles** writes the complete selected market, including the partial last minute.

The indicator panel follows the live indicator consumer. Only the first valid version of an ID per market minute advances its windows, including a unique late trade. IDs with conflicting payloads are flagged. Timestamps use UTC with up to six fractional digits. The downloaded example is the small regression fixture. Benchmarks and restart results always come from repository fixtures.

The HTML embeds up to 50,000 input rows across all markets. Treat it like the source data when sharing. For a larger dataset, use the streaming command above. The CLI never uploads the file.
