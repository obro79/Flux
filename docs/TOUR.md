# All documents

Start with [the offset rule](ARCHITECTURE.md#the-offset-rule), which is the core of the pipeline, or with [the routing study](ROUTING-BENCHMARK.md), if you care more about research.

| Page | What it answers |
|---|---|
| **Pipeline** | |
| [Architecture](ARCHITECTURE.md) | How a trade gets from an exchange into a candle, what survives a crash and what does not |
| [Crash test](RECOVERY.md) | What happens when a worker is killed at the worst moments |
| [Exchange feeds](EXCHANGES.md) | How the four exchanges differ, and what a lost connection costs |
| [Benchmarks](BENCHMARK.md) | How fast the parts are, and what the timers leave out |
| [Load test](LOAD.md) | How much the path from Kafka to the databases carries, and what happens above that |
| [Indicators](INDICATORS.md) | The ten formulas, and what moving two of them to Rust gained |
| [WebSocket prices](WEBSOCKETS.md) | How one read loop serves many clients |
| [CSV replay](CSV.md) | How to run your own trades through the same candle code and compare the result |
| [Dashboard](TELEMETRY.md), [running it on one host](OPERATIONS.md) | What to look at when a number looks wrong |
| **Research** | |
| [Routing study](ROUTING-BENCHMARK.md) | When a router should give up a split order |
| [Life of a quoted saving](EXECUTION.md) | How much of a saving is left after a quarter of a second and after one second |
| **Site** | |
| [The Markets site](TERMINAL.md) | How the browser joins history with live trades, and how the simulated fills are calculated |
| [The live Kafka run](OBSERVATORY.md) | What the button on the Pipeline page starts, and its limits |

## Try the site in three minutes

1. Open [90 days of BTC](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=1440&range=2160&studies=ema,volume,spread) with the price differences between exchanges below the chart.
2. Open [a trade that arrives at the deadline](https://flux-markets.vercel.app/lab.html#deadline). One more second of waiting changes the candle's close from 90,006 to 90,012.
3. Open [Pipeline](https://flux-markets.vercel.app/pipeline.html). It shows a recorded run of the Python pipeline, in an older version whose candles do not say yet whether they are complete. **Start live run** starts or joins a new one.

## The offline replay

`make demo` writes one HTML file from made-up trades. It works without a connection. In **Compare**, choose **Try the two-file example**: with five seconds of waiting, one BTC candle differs from the reference and one ETH candle is missing. With six seconds all five match. [CSV replay](CSV.md#compare-with-reference-candles) does the same check in the terminal.

![A late BTC trade marked in the replay](replay.png)

## Results at a glance

Every number links to its recorded file. They are separate checks of single parts. How much the whole pipeline can carry is in the [load test](LOAD.md).

| Check | Result | Page |
|---|---|---|
| [Worker killed nine times](results/recovery-kills.json) | After every kill the stored candle was right or marked. The one trade that came too late was counted once | [Crash test](RECOVERY.md) |
| [20,000 random feeds with kills](results/random-candles.json) | No wrong candle without a mark, with the code and the test of December 27. 1,500 more used PostgreSQL | [Architecture](ARCHITECTURE.md#how-this-is-tested) |
| [Candle engine](results/engine.json) | 986,764 trades a second, 600 of 600 candles match | [Benchmarks](BENCHMARK.md#candle-engine) |
| [1,000 WebSocket clients](results/websocket.json) | All got the update, on one machine and without Kafka | [WebSocket prices](WEBSOCKETS.md) |
| [Repeated records](results/snapshots.json) | Both Redis workers skipped an exact repeat and a changed one, and moved on | [Dashboard](TELEMETRY.md#snapshot-decisions) |
| [One worker stopped](results/isolation.json) | The other two went on, 248 trades each | [Dashboard](TELEMETRY.md#worker-isolation-experiment) |
| [Database or Redis unreachable](results/readiness.json) | `/ready` said so, and recovered | [WebSocket prices](WEBSOCKETS.md#readiness-check) |
| [Four live feeds to CSV](results/capture.json) | 3,865 trades in 135 seconds, 33 candles | [Exchange feeds](EXCHANGES.md#capture-to-csv) |
| [48 markets](results/markets-48.json) | The site's own feed code got a valid order book from all 48. A separate Kafka run got prices for 37 | [Exchange feeds](EXCHANGES.md#coverage-across-48-markets) |
| [Two indicators in Rust](results/native.json) | All ten 2.5 times as fast | [Indicators](INDICATORS.md#optional-rust-acceleration) |

## Tests

```sh
uv run pytest -q
uv run ruff check .
node --test tests/browser/*.test.js
make verify-routing      # the routing study, nothing to install
make smoke               # needs the local Docker stack
```

[CI](../.github/workflows/ci.yml) also runs the crash test, the readiness check and 100 WebSocket clients against real services.
