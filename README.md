# Flux

[![CI](https://github.com/obro79/Flux/actions/workflows/ci.yml/badge.svg)](https://github.com/obro79/Flux/actions/workflows/ci.yml)

A live market data pipeline in Python, and research on the data it carries. Trades from four crypto exchanges go through Kafka and become candles in PostgreSQL and live prices in Redis.

**[Open the live site](https://flux-markets.vercel.app/)** · [Architecture](docs/ARCHITECTURE.md) · [Research](research/README.md) · [Tour](docs/TOUR.md)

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

**The hard part is a crash in the middle of a minute.** A candle is only written when its minute is over, so the trades of an open minute are only in memory. Each worker therefore holds back its Kafka offset until every earlier minute is in the database. After a crash it reads those trades again, and a unique key in the database stops the same candle from being stored twice.

| What was checked | Result |
|---|---|
| Worker killed before it stored a minute, and again after storing it but before telling Kafka | Six records read again, [one correct candle](docs/RECOVERY.md) |
| Candle engine alone, one thread | [987,000 trades a second](docs/BENCHMARK.md), half of the updates in 0.9 µs, 99% in 4.1 µs |
| Its candles against a separate, slower calculation | 600 of 600 the same in each run |
| One price update to 1,000 WebSocket clients | [All 1,000 got it](docs/WEBSOCKETS.md), from one read loop |

These ran on one laptop. The candle engine's speed leaves out Kafka, the network and the database, and none of it is proof of what the whole pipeline carries.

## Run it

```sh
make demo                 # replay in one HTML file, no services needed. Needs uv
```

For the whole pipeline, with Docker:

```sh
cp .env.example .env
docker compose up -d
uv sync --frozen && uv run run.py     # API docs at http://localhost:8000/docs
```

## Research

- **[Which exchange moves first?](research/README.md)** An estimator for delays between exchanges whose prices change at different moments, tested on made-up data with a known answer.
- **[Is a split order still cheaper when it arrives?](docs/ROUTING-BENCHMARK.md)** In two simulations of about 33,000 orders each, a more careful router lost to the best single exchange less often (677 → 504 and 1,744 → 981). It could not lose more often, because it falls back to that exchange. There is no sign that it saved more on average.

No orders were ever sent, and nothing here has made or lost money.

[![The Flux site: BTC prices, exchange spreads, the order book and the trade tape](web/preview.png)](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=5&studies=ema,volume,spread)

The site connects your browser straight to the exchanges. The pipeline is separate, and its [page](https://flux-markets.vercel.app/pipeline.html) can start a three-minute live run. The [tour](docs/TOUR.md) shows the rest.

There is also a C++ project that grew out of this one: [flux-engine](https://github.com/obro79/flux-engine), order books and a small exchange that survive crashes.

[Owen Fisher](https://github.com/obro79) · [MIT](LICENSE)
