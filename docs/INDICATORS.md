# Streaming indicators

Each exchange and product has its own `IndicatorSet`. One call to `add(price)` advances all ten outputs using a finite positive trade price. Windows count **trades in arrival order**. A 20-trade window can span seconds or hours. The live snapshot worker and both report engines [filter repeats and ID conflicts](TELEMETRY.md) before advancing the window. A unique late arrival still counts. Calling the numerical class directly bypasses that filter. Each new instance starts cold and returns `None` for unavailable values.

| Output | First trade | Calculation |
| --- | ---: | --- |
| `sma_5` | 1 | Mean of up to five prices |
| `ema_12` | 1 | Current price through trade 11, then an EMA seeded with the first 12-price mean |
| `rsi_14` | 15 | Wilder smoothing of gains and losses, seeded with 14 changes. Zero average loss returns 100, including a flat series |
| `bb_middle_20` | 20 | Mean of the last 20 prices |
| `bb_lower_20`, `bb_upper_20` | 20 | Middle band minus or plus two population standard deviations |
| `volatility_20` | 21 | Population standard deviation of the last 20 natural log price returns. A value of 0.01 represents 1% per trade, without annualization |
| `macd` | 26 | EMA(12) minus EMA(26) |
| `macd_signal`, `macd_histogram` | 34 | EMA(9) of available MACD values, and MACD minus that signal |

All EMAs start with a full-window arithmetic mean and then weight new values by 2 / (period + 1). MACD reuses the public fast EMA. Both outer bands use the same price moments. In the Python implementation, prices or returns are expressed as integer multiples of a shared power of two. This keeps sums and sums of squares exact through eviction, avoiding cancellation when prices are close. Storage is proportional to the window. The normal update requires no rescan. If the variance overflows or underflows, Python uses the standard library’s population deviation on the short window.

## Optional Rust acceleration

Python handles the indicators, validation and output names. Installing [one PyO3 extension](../native/src/lib.rs) moves just the two 20-trade statistics windows into Rust. They supply the Bollinger bands and volatility. The default installation and the offline demo require only Python dependencies.

With stable Rust, Cargo and the usual Flux dependencies installed, run either command from the repository root. The extension is built for that invocation.

```sh
uv run --with ./native python -m scripts.benchmark_native
uv run --with ./native python -m services.consumer.main
```

The second command starts the real consumer and requires the configured brokers and stores. For a local comparison without services, run only the first command. The consumer’s Prometheus endpoint at `/metrics` reports `indicator_moments_info` with the active `backend` label set to `python` or `rust`. To force the Python reference in code, construct `IndicatorSet(moments_factory=RollingMoments)` with both names imported from `services.consumer.indicators`.

The Rust version stores a ring of prices. Every update makes two short passes over the ring in coordinates relative to one observation. This keeps small differences visible at large prices and removes the effect of an outlier as soon as it leaves. Work grows linearly with the window size, so the optimization is confined to the two short windows. Python retains exact integer sums. Both versions handle the case where the standard deviation fits in a float and the variance does not. Floating-point results may differ in the last few bits.

### Reproducing the result

Two local invocations measured the combined cost of updating ten indicators. Each used the same 100,000 prices (seed 42) and seven trials per implementation. Both runs rounded to a **2.5×** speedup. The public benchmark view shows the first run.

| Run | Python median per update | Python with Rust windows | Ratio of medians |
| --- | ---: | ---: | ---: |
| [Original](results/native.json) | 2,420 ns | 955 ns | 2.54× |
| [Repeat](results/native-repeat.json) | 2,170 ns | 872 ns | 2.49× |

The ratios use unrounded medians. These timings describe this machine and workload. A repeat with the same seed checks reproducibility on the same input distribution.

The benchmark checks all ten fields on each of 100,000 seeded prices before timing, including which outputs are still warming up. Numeric comparisons use relative tolerance `1e-12` and absolute tolerance `1e-14`. Seven trials alternate backend order, build fresh state and report the median of each run’s average. The timer includes the Python loop, calls across the language boundary and the result dictionary. Generation, validation of results, Kafka, Redis and networking are outside the timer.

```sh
cargo test --manifest-path native/Cargo.toml --locked
uv run --with ./native python -m pytest -q tests/test_native_indicators.py tests/test_indicator_catalog.py
```

## Measuring SMA cost

```sh
uv run python -m scripts.benchmark_indicators --events 100000 --runs 5 --seed 42
```

The script compares the previous deque rescan with today's `RunningSMA` at 5, 50, 500 and 2,000 trades. The current implementation uses Python's built-in sum for at most 50 prices, where Python-level compensation can cost more than a short rescan. Longer windows use a Neumaier-compensated running sum for additions and removals.

Both implementations receive the same seeded uniform prices between 50,000 and 60,000. Every result is checked before timing at a relative tolerance of 1e-12. Trials alternate implementation order and start with empty state. Each reported median is taken over run averages in nanoseconds per update. `rescan_over_adaptive` above 1 means the current version was faster. Large-window gains do not apply to the default five-trade SMA.

`indicator_set_median_ns` separately times all ten outputs together, including result dictionary creation. Timers include Python iteration, calls and warm-up. Generation, correctness checks, Kafka, Redis and network costs are excluded.
