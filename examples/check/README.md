# Where did the 12:00 candle go?

Replay eight synthetic arrivals across two markets. Find the two lines that explain why the default candles differ from the reference. All times are UTC.

From the repository root with the [CSV prerequisites](../../docs/CSV.md) installed, run the following. Each command prints diagnostics. A successful comparison prints no diff.

```sh
d=examples/check
python -m scripts.replay_csv "$d/trades.csv" --grace-seconds 5 | tr -d '\r' | diff -u "$d/expected.csv" -
diff -u "$d/expected.csv" "$d/reference.csv"
python -m scripts.replay_csv "$d/trades.csv" --grace-seconds 6 | tr -d '\r' | diff -u "$d/reference.csv" -
```

The middle command intentionally shows the two discrepancies and exits 1.

| Grace | Accepted | Duplicate | Late | Invalid | Candles |
| --- | ---: | ---: | ---: | ---: | ---: |
| 5 seconds | 5 | 1 | 2 | 0 | 4 |
| 6 seconds | 7 | 1 | 0 | 0 | 5 |

At five seconds the 12:00 minute closes **before** processing the arrival at 12:01:05. Moving the cutoff to 12:01:06 admits both delayed trades.

- Line 7 arrives exactly at 12:01:05. Coinbase trade 903 adds 0.125 BTC at 90,012. The high and close rise from 90,006 to 90,012, volume from 0.375 to 0.5, trade count from two to three and VWAP from 90,004 to 90,006.
- Line 8 arrives at 12:01:05.500. Kraken trade 702 is the only ETH trade for 12:00, so the entire minute appears at six seconds.

In both runs, trade 901 sets the BTC open at 90,000 despite arriving after 902. The repeat of 902 on line 5 contributes no volume.
