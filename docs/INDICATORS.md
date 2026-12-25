# Streaming indicators

Each exchange and product has its own `IndicatorSet`. `add(price)` advances all ten outputs. Windows count **trades in arrival order**, so a 20-trade window can span seconds or hours. The live snapshot worker and both report engines [filter repeats and ID conflicts](TELEMETRY.md) first. Calling the class directly skips that filter. Unavailable values are `None`.

| Output | First trade | Calculation |
| --- | ---: | --- |
| `sma_5` | 1 | Mean of up to five prices |
| `ema_12` | 1 | Current price through trade 11, then an EMA seeded with the 12-price mean |
| `rsi_14` | 15 | Wilder smoothing, seeded with 14 changes. Zero average loss returns 100, including a flat series |
| `bb_middle_20` | 20 | Mean of the last 20 prices |
| `bb_lower_20`, `bb_upper_20` | 20 | Middle band minus or plus two population standard deviations |
| `volatility_20` | 21 | Population standard deviation of the last 20 log returns, per trade, not annualized |
| `macd` | 26 | EMA(12) minus EMA(26) |
| `macd_signal`, `macd_histogram` | 34 | EMA(9) of MACD, and MACD minus that signal |

Python keeps the 20-trade sums and sums of squares as exact integers in units of a shared power of two. This avoids cancellation when prices are close.

## Optional Rust acceleration

[One PyO3 extension](../native/src/lib.rs) moves the two 20-trade statistics windows (Bollinger bands and volatility) into Rust. It rescans the window on every update. The default install needs only Python dependencies. With stable Rust and Cargo, run from the repository root.

```sh
uv run --with ./native python -m scripts.benchmark_native
uv run --with ./native python -m services.consumer.main   # real consumer, needs brokers and stores
```

Two runs on an Apple M4 (macOS arm64, Python 3.12.12) timed all ten indicators, on 100,000 seeded prices (seed 42), with seven trials per implementation.

| Run | Python median per update | Python with Rust windows | Ratio of medians |
| --- | ---: | ---: | ---: |
| [Original](results/native.json) | 2,420 ns | 955 ns | 2.54× |
| [Repeat](results/native-repeat.json) | 2,170 ns | 872 ns | 2.49× |

The timer includes the Python loop, calls into Rust and the result dictionary. It excludes generation, output checks, Kafka, Redis and networking. Before timing, all ten fields are compared between the two versions on every price, including warm-up, with relative tolerance 1e-12 and absolute tolerance 1e-14.

```sh
cargo test --manifest-path native/Cargo.toml --locked
uv run --with ./native python -m pytest -q tests/test_native_indicators.py tests/test_indicator_catalog.py
```

## SMA cost

```sh
uv run python -m scripts.benchmark_indicators --events 100000 --runs 5 --seed 42
```

This compares the previous deque rescan with the current `RunningSMA`. In [the recorded run](results/indicators.json) (macOS arm64, Python 3.12.12, median of five runs on seeded uniform prices), the current version took 210 ns per update against 4,140 ns at a 2,000-price window. At five prices, the default, it took 88 ns against 84 ns, so it gained nothing there. It uses built-in `sum` up to 50 prices and a compensated running sum above that. Generation, correctness checks, Kafka, Redis and networking are not timed.
