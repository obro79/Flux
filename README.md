# Flux

[![CI](https://github.com/obro79/Flux/actions/workflows/ci.yml/badge.svg)](https://github.com/obro79/Flux/actions/workflows/ci.yml)

A live market data pipeline in Python. It collects trades from four crypto exchanges, sends them through Kafka, and turns them into one-minute candles in PostgreSQL and live prices in Redis. It also has two studies of how prices differ between exchanges.

**[How it recovers from a crash](docs/ARCHITECTURE.md#the-offset-rule)** (five minutes) · [Research](research/README.md) · [Live site](https://flux-markets.vercel.app/), a separate browser app with [a recorded run of an older version](https://flux-markets.vercel.app/pipeline.html) of this pipeline · [All documents](docs/TOUR.md)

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

**The hard part is a crash in the middle of a minute.** A candle is written a few seconds after its minute ends, so until then its trades are not in the database. The candle worker therefore never moves its Kafka offset past the first trade of a candle that can still change. After a restart it reads those trades again. It may then have only part of an older minute, so [a rule in the database](docs/ARCHITECTURE.md#the-range-rule) never lets a candle with fewer trades replace a fuller one.

**Every candle is right, or says that it may not be**, with [a short list of exceptions](docs/ARCHITECTURE.md#what-this-does-not-protect). A lost connection, a trade that came too late or a minute that only the clock closed is marked on the candle, with the reason. A candle counts as complete about a minute after its end, because until then a late trade still corrects it.

| What was checked | Result |
|---|---|
| Candle worker killed nine times around storing, correcting and settling one minute | [After every kill the stored candle was right or marked](docs/RECOVERY.md). The one trade that came too late was counted once. CI repeats it with a real Kafka and PostgreSQL |
| 20,000 random feeds with late trades, lost connections and 33,902 kills, against a fake Kafka | [Every wrong candle was marked](docs/ARCHITECTURE.md#how-this-is-tested) |
| One real day of Nasdaq on a laptop: 7,038,481 trades | [Put into Kafka in 134 seconds, then turned into candles in 109](docs/LOAD.md#the-real-nasdaq-trades). All 905,246 candles equal a separate calculation |
| Highest rate on that laptop, made-up trades, 20 seconds at a time | [36,000 trades a second](docs/LOAD.md#the-highest-rates) from the real publisher to the databases. The workers alone, fed by a test generator, 120,000. All candles were right |
| Candle worker killed at 8,000 trades a second | [Reads again within a second](docs/LOAD.md#reading-again-after-a-kill), and has caught up after 1.6 seconds |
| One price update to 1,000 WebSocket clients on the same machine | [All 1,000 got it](docs/WEBSOCKETS.md), from one loop that reads Redis |

For scale, a [recorded live run](docs/results/kafka-live.json) had 3,642 trades in under three minutes.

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

[The site](https://flux-markets.vercel.app/) does not use the pipeline: its live trades and order books go straight from the exchanges to your browser. Its [Pipeline page](https://flux-markets.vercel.app/pipeline.html) shows a recorded run of the Python pipeline and can start a live one of three minutes, within a daily limit. It runs an older version, whose candles do not say yet whether they are complete.

A C++ project grew out of this one: [flux-engine](https://github.com/obro79/flux-engine), order books and a small exchange that survive crashes.

[Owen Fisher](https://github.com/obro79) · [MIT](LICENSE)
