# Benchmarks

Each number here is for one part on its own, in memory. None of them says how much the whole pipeline can carry.

## Candle engine

| [Recorded run](results/engine.json), Python 3.12.12, Apple silicon | |
|---|---:|
| Trades a second, middle of three runs of one million | **986,764** |
| One update, half of them within | 0.875 µs |
| One update, 99% within, not counting the closing of a minute | 4.125 µs |
| Candles that matched the separate calculation | 600 of 600 |

**What is timed.** One Python thread, adding trades that are already parsed and closing the minutes. Making the trades, Pydantic validation, Kafka, the network and the database are left out. The time for one update comes from a separate pass that samples every 101st call and leaves out closing a minute.

**What the trades look like.** Made up, from a fixed seed: two exchanges, three products, times shuffled within the minute. 970,200 were accepted, 19,800 were repeats and 10,000 came too late. This tests reordering and does not look like a live feed. All three runs use the same trades, so the second and third say something about speed and nothing more about correctness.

**What it is checked against.** A second, simpler calculation removes the repeats, sorts all trades and adds with `math.fsum`. Every accept, repeat and late decision must match, and every candle to a relative 1e-11. Both sides break a tie between two trades with the same time in the same way, by comparing IDs as text, so this check cannot find a mistake in that rule.

```sh
uv run python -m scripts.benchmark --events 1000000 --runs 3 --seed 42 --json    # or: make benchmark
```

## Browser trade store

The site keeps recent trades in a [store](../web/live-store.mjs) in the browser. The [recorded run](results/terminal.json) on an Apple M4 with Node 24.18.0 had a middle value of **1,614,653 trades a second** over three runs, and 99% of sampled inserts took at most 1.958 µs. It does less work per trade than the Python engine, so do not compare the two.

Of 250,000 made-up trades across 48 markets, 240,382 were accepted, 4,810 were exact repeats and 4,808 had a known ID with different content. All 13,198 candles matched a separate calculation. The store remembers 65,536 IDs, and three trades that it had already forgotten were accepted a second time.

```sh
node scripts/benchmark_terminal.mjs --events 250000 --runs 3 --seed 42
```

## Elsewhere

[Indicators, in Python and with Rust](INDICATORS.md) · [1,000 WebSocket clients](WEBSOCKETS.md) · [Router calculation times](ROUTING-BENCHMARK.md#calculation-times)
