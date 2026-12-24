# Flux

[![CI](https://github.com/obro79/Flux/actions/workflows/ci.yml/badge.svg)](https://github.com/obro79/Flux/actions/workflows/ci.yml)

A market data engine and a small exchange in C++20, built to lose a machine and carry on. No libraries.

**Start here: [engine/](engine/README.md)** · [Design notes](engine/DESIGN.md) · [How it was built](engine/HOW-IT-WAS-BUILT.md)

```
 feed A ──► recorder A ──► log A ──┐
                                   ├──► engine: 48 order books ──► best prices, cost of a whole order
 feed B ──► recorder B ──► log B ──┘

 traders ◄──► exchange ──► one log on two machines ──► matching core ──► reports and prices
```

Every input goes into a numbered log before anything is answered. Everything else can be rebuilt from that log, and the tests check that it is: they kill, freeze, cut off and damage the real programs while they run.

| What | Result |
|---|---|
| Replay of real market messages, an answer after each | 2.6 million a second on one core |
| Matching core alone | 18 million accepted commands a second on one core |
| Order sent until its report, exchange on one machine | half within 50 µs, 99% within 84 µs |
| The same with a copy on a second machine first, in memory | half within 111 µs, 99% within 176 µs |
| Leading machine killed until a trader hears from the other | 0.25 s, at worst 0.28 s in 40 kills |

All on one laptop, with both "machines" on it, so the time on a cable is missing. The [engine page](engine/README.md#speed) has the conditions, the commands and the slower cases.

It does not trade, it has never run on two real computers, and AI agents wrote nearly all of the code. [How it was built](engine/HOW-IT-WAS-BUILT.md) says who did what.

```sh
cd engine
make -j4 all tests && make check   # needs clang and make. On Linux add CXX=clang++
make demo                          # a page on 127.0.0.1:8600 with buttons that kill things
```

## The site and the pipeline

Flux began as a [live market site](https://flux-markets.vercel.app/) for 12 coins on four exchanges, in Python and JavaScript. It does not use the C++ engine.

[![The Flux site: BTC prices, exchange spreads, the order book and the trade tape](web/preview.png)](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=5&studies=ema,volume,spread)

- **[Take the tour](docs/TOUR.md)**: charts, order books, replay, and what was measured.
- **[Kafka pipeline](docs/ARCHITECTURE.md)**: trades become candles in PostgreSQL and quotes in Redis. A [killed worker](docs/RECOVERY.md) replays its messages and stores each candle once.
- **[Routing study](docs/ROUTING-BENCHMARK.md)**: does splitting an order over exchanges still pay after a delay? A more careful router lost to the best single exchange less often in both runs (677 → 504 and 1,744 → 981 of about 33,000 simulated orders each). It did not save more on average: −0.15¢ an order in the first run, and in the second a change that could be chance (−9.4¢ to +7.0¢). These are simulations, with no orders sent.

To run the site's replay offline, with [uv](https://docs.astral.sh/uv/) installed: `make demo`. The rest is in the [tour](docs/TOUR.md#run-the-pipeline-locally).

Built by [Owen Fisher](https://github.com/obro79) · [MIT](LICENSE)
