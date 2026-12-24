# Flux

[![CI](https://github.com/obro79/Flux/actions/workflows/ci.yml/badge.svg)](https://github.com/obro79/Flux/actions/workflows/ci.yml)

A market data engine and a small exchange in C++20, with no third-party libraries. Both come back from their logs after a crash. The exchange can also run on two machines, and goes on when it loses one.

**Start here: [engine/](engine/README.md)** · [Design notes](engine/DESIGN.md)

```
 feed A ──► recorder A ──► log A ──┐
                                   ├──► engine: 48 order books ──► best prices, cost of a whole order
 feed B ──► recorder B ──► log B ──┘

 traders ◄──► exchange ──► one log on two machines ──► matching core ──► reports and prices
```

Every market message and every order goes into a numbered log before anyone hears its result, and the rest can be rebuilt from that log. A third program votes, so the two machines never both lead. The tests kill, freeze, cut off and damage the real programs while they run, and bugs are planted to see if the tests notice.

| What | Result |
|---|---|
| Replay of 14 minutes of real messages (not in this repo), an answer after each | 2.6 million a second on one core |
| Matching core alone, no network or log | 18 million orders, cancels and changes a second on one core |
| Order sent until its report, one machine, on disk up to a second later | half within 50 µs, 99% within 84 µs |
| The same, once a second machine also has it in memory | half within 111 µs, 99% within 176 µs |
| The same, once both machines have it on disk | half within 16 ms, 99% within 24 ms |
| Leading machine killed until a trader hears from the other, orders on disk | 0.25 s, of which 0.2 s is a set wait. At worst 0.28 s in 40 kills |

All on one laptop, with both "machines" on it, so the time on a cable is missing. The engine has never run on two real computers or on a live exchange feed, and it does not trade. [Conditions and commands](engine/README.md#speed).

AI agents wrote and reviewed nearly all of the code. Owen Fisher chose the goal and directed them. [How it was built](engine/HOW-IT-WAS-BUILT.md) says what the reviews found and what they missed.

```sh
cd engine
make -j4 all tests && make check   # needs clang. On Linux add CXX=clang++ to each make
make demo                          # needs Python 3.12 too. Kill the recorders and the engine on 127.0.0.1:8600
```

## The site and the pipeline

Flux began as a Python and Kafka pipeline for market data. Later it got a [live market site](https://flux-markets.vercel.app/) in JavaScript, for 12 coins on four exchanges. Neither uses the C++ engine.

[![The Flux site: BTC prices, exchange spreads, the order book and the trade tape](web/preview.png)](https://flux-markets.vercel.app/?asset=BTC&venue=coinbase&minutes=5&studies=ema,volume,spread)

- **[Take the tour](docs/TOUR.md)**: charts, order books, replay, and what was measured.
- **[Kafka pipeline](docs/ARCHITECTURE.md)**: trades become candles in PostgreSQL and quotes in Redis. A [killed worker](docs/RECOVERY.md) replays its messages and stores each candle once.
- **[Routing study](docs/ROUTING-BENCHMARK.md)**: when should a router give up splitting an order, because prices may move before it arrives? In two simulations of about 33,000 orders each, a more careful router lost to the best single exchange less often (677 → 504 and 1,744 → 981). It could not lose more often, because it falls back to that exchange. There is no sign that it saved more on average.

For a replay page that works offline, run `make demo` in the top folder, not in `engine`. It needs [uv](https://docs.astral.sh/uv/). The rest is in the [tour](docs/TOUR.md#run-the-pipeline-locally).

[Owen Fisher](https://github.com/obro79) · [MIT](LICENSE)
