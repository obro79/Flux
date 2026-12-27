# Flux

[![CI](https://github.com/obro79/Flux/actions/workflows/ci.yml/badge.svg)](https://github.com/obro79/Flux/actions/workflows/ci.yml)

A live market data pipeline in Python. It collects trades from four crypto exchanges, sends them through Kafka, and turns them into one-minute candles in PostgreSQL and live prices in Redis. It also has two studies of how prices differ between exchanges.

**[How it recovers from a crash](docs/ARCHITECTURE.md#the-offset-rule)** (five minutes) · [Research](research/README.md) · [Live site](https://flux-markets.vercel.app/), a separate browser app with [a recorded run of this pipeline](https://flux-markets.vercel.app/pipeline.html) · [All documents](docs/TOUR.md)

```mermaid
flowchart LR
    F["Coinbase, Kraken, Bitstamp, Bitfinex"] -->|WebSockets| N[Normalize]
    N --> K[[Kafka]]
    K --> C[Candles] --> P[(PostgreSQL)]
    K --> Q[Prices and indicators] --> R[(Redis)]
    P --> A[FastAPI]
    R --> A
    A --> W[REST and WebSockets]
```

**The hard part is a crash in the middle of a minute.** A candle is written a few seconds after its minute ends, so until then its trades are not in the database. The candle worker therefore never moves its Kafka offset past the first trade of a candle that can still change. After a restart it reads those trades again. Each stored candle knows which Kafka records it was made from, and only a candle from at least the same records may replace it.

**Every candle is right, or says that it may not be**, with [a short list of exceptions](docs/ARCHITECTURE.md#what-this-does-not-protect). A lost connection, a trade that came too late or a minute that only the clock closed is marked on the candle, with the reason. A candle counts as complete about a minute after its end, because until then a late trade still corrects it.

| What was checked | Result |
|---|---|
| Candle worker killed nine times around storing, correcting and settling one minute | [Never a wrong candle without a mark](docs/RECOVERY.md), and no trade lost or counted twice. Nine made-up records in one market. CI repeats it with a real Kafka and PostgreSQL |
| The offline replay's candle engine alone, one thread, made-up trades | [987,000 trades a second](docs/BENCHMARK.md). 99% of updates took about 4.1 µs or less, not counting the closing of a minute |
| Its candles against a separate, simpler calculation | [600 of 600 match](docs/BENCHMARK.md) |
| Whole pipeline, one real day of Nasdaq: 7,038,481 trades as fast as they go through | [905,246 of 905,246 candles right](docs/LOAD.md#before-and-now-december-27), on one laptop |
| How much it carries on that laptop, made-up trades, 20 seconds at a time | [36,000 trades a second](docs/LOAD.md#the-highest-rates) for one publisher, 120,000 for the workers with two in each group. All candles were right |
| One price update to 1,000 WebSocket clients on the same machine | [All 1,000 got it](docs/WEBSOCKETS.md), from one loop that reads Redis |

The engine's speed leaves out decoding messages, Kafka, the network and the database. It is not the speed of the whole pipeline. For scale, a [recorded live run](docs/results/kafka-live.json) had 3,642 trades in under three minutes.

**What can still be lost:** trades sent or still on their way while a feed, the ingestion process or Kafka is down, and trades that arrive more than about a minute after their candle was stored. The candle is then marked as incomplete. It is not marked, for example, if an exchange leaves out trades without closing the connection. [All the exceptions](docs/ARCHITECTURE.md#what-this-does-not-protect)

## Run it

`make demo` needs only [uv](https://docs.astral.sh/uv/). It writes a replay of made-up trades to `flux-replay.html`, which opens in a browser without a server. Delete the file before you run it again.

The whole pipeline needs Docker, uv, a C compiler and the PostgreSQL headers (`libpq-dev` on Ubuntu):

```sh
cp .env.example .env
docker compose up -d --wait postgres redis kafka
uv sync --frozen && uv run run.py     # REST docs at http://localhost:8000/docs
```

## Research

- **[Which exchange moves first?](research/README.md)** The same coin trades on several exchanges, and their prices do not change at the same moment.
- **[When should a router give up a split order?](docs/ROUTING-BENCHMARK.md)** A split over several exchanges can look cheaper and stop being so before it arrives. In two short recordings of order books, a more careful rule lost to the best single exchange less often, as any rule that falls back to that exchange must. It **did not save more**: its average was 0.15¢ an order lower in one run and 1.43¢ lower in the other, and neither difference is firm. These are simulations, no orders were sent. The rules are JavaScript, the checks are Python.

## Live site

[![The Flux site: BTC prices, exchange spreads, the order book and the trade tape](web/preview.png)](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=5&studies=ema,volume,spread)

[The site](https://flux-markets.vercel.app/) does not use the pipeline: its live trades and order books go straight from the exchanges to your browser. Its [Pipeline page](https://flux-markets.vercel.app/pipeline.html) shows a recorded run of the Python pipeline and can start a live one of three minutes, within a daily limit.

A C++ project grew out of this one: [flux-engine](https://github.com/obro79/flux-engine), order books and a small exchange that survive crashes.

[Owen Fisher](https://github.com/obro79) · [MIT](LICENSE)
