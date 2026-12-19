# Replaying a million trades locally

Run from the repository root with Python 3.12 and the locked dependencies. No exchange credentials or running services are required.

```sh
uv sync --frozen --dev
uv run python -m scripts.benchmark --events 1000000 --runs 3 --seed 42 --json
```

The CLI prints one JSON report on success and exits nonzero on a mismatch. Omit `--json` for a line-by-line summary. Use `--events 10000 --runs 1` for a quick check.

## What the result means

**Throughput** counts all submitted trades per second on one Python thread, including duplicate and late attempts. Each run has its own production `CandleAggregator`. The timer covers iteration, `add_trade`, collecting statuses, minute flushes with `flush_ready`, and the final `flush_all`. Runs take turns on each prebuilt batch. The report gives elapsed seconds and rates per run, plus the median rate. There is no discarded warm-up.

**Update latency** measures a single `add_trade` call with `perf_counter_ns` in a separate replay on a fresh aggregator. It samples the first and every 101st subsequent call in each on-time and delayed group, yielding 10,000 samples for a million events. Percentiles use nearest ranks in microseconds and include timer overhead. Flushes fall outside these samples.

Trade generation, Pydantic construction, the oracle and comparisons are outside both timers. These figures describe in-memory aggregation only. They cannot establish sustainable exchange, Kafka, database or API throughput, or end-to-end latency. Compare runs on similar hardware under similar load. The report includes OS, Python, logical CPU count and CPU model or architecture when model access is restricted.

## Workload and correctness

Each batch spans one synthetic UTC minute and holds at most 10,000 attempts. A seeded generator picks Coinbase or Kraken, BTC-USD, ETH-USD or SOL-USD, and a random millisecond in that minute. Every 50th attempt repeats the preceding trade. The last 1% of each batch (rounded down) arrives after the engine seals the minute at its end plus five seconds. Sealing takes precedence over duplicate detection. For one million attempts, expect 970,200 accepted, 19,800 duplicate, 10,000 late and 600 candles per run. The out-of-order count is a subset of accepted trades arriving behind the latest timestamp already seen for their market in that minute. Uniformly shuffled timestamps deliberately stress reordering and do not model live exchange traffic.

The independent oracle uses the known minute and delivery split. It deduplicates by exchange, product and trade ID within the minute, sorts by event time then lexicographic ID, and computes volume and VWAP with `math.fsum`. Each timed run must match every status in arrival order, emit each expected candle once at the scheduled flush, and leave no extra candles at shutdown. Keys and integer counts must match exactly. OHLC, volume and VWAP use relative tolerance `1e-11` and absolute tolerance `1e-12` to accommodate floating-point accumulation order.

`oracle_sha256` fingerprints sorted reference candle keys and values as newline-delimited JSON. Compare it across identical seeds, event counts and Python versions. It excludes timings and hardware. All engine outputs are compared directly against the reference before the report is printed.

## Browser trade store

Run the same [in-memory store](../web/live-store.mjs) used in Markets on a single Node thread.

```sh
node scripts/benchmark_terminal.mjs --events 250000 --runs 3 --seed 42
```

The [recorded run](results/terminal.json) on an Apple M4 using Node 24.18.0 had a median of **1,614,653 attempts/s** across three passes. A separate pass sampled 2,476 insertions and measured **1.958 µs p99** including timer overhead. No pass was discarded. Timing covers adding an event and saving its classification. It excludes generating data, checking results, queries, merging history, rendering, network and storage. These numbers measure a narrower operation than the Python benchmark.

Each seeded pass cycles through all 48 markets, with 50 ms of simulated time between attempts and up to 30 s of timestamp jitter. Identifiers repeat across markets. Of 250,000 attempts, 240,382 were accepted, 4,810 were exact repeats and 4,808 conflicted with an earlier payload. The workload probes both sides of the 65,536-entry deduplication boundary. Three previously evicted trades were accepted again, demonstrating the limit of a bounded FIFO. The store indexes the original ID under its market and UTC minute. One global ring evicts accepted entries in arrival order. A replayed or conflicting ID never extends its time in the index.

The verifier checks every decision and compares each retained tape against accepted arrivals. It independently sorts accepted trades by exchange time and trade ID, then rebuilds open, high, low, close and volume for 1, 5, 15, 60 and 1,440 minutes. All **13,198** candles matched in every pass. A mismatch aborts the command before it prints rates.
