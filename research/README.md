# Which exchange moves first?

When a coin's price moves, which exchange moves first, by how long, and could anybody use it after costs?

**No result on real data is published yet.** Every number below was measured on made-up quotes with a known answer.

```sh
make research                                                      # made-up quotes, truth beside estimate, seconds
uv run --group research python -m research.study quotes.parquet    # recorded quotes
uv run --group research python -m research.fake --seeds 200        # how often is it right? 7 minutes on 4 cores
```

The study writes `leadlag.csv` and `leadlag.html` to `research/out`. The page needs no network.

## Input

One row each time the best bid or ask of a market changes, sorted by `t_ns`: `t_ns` (when we received it, ns), `sent_ns`
(the exchange's own time, if it gives one), `asset`, `venue`, `bid`, `ask`, `bid_qty`, `ask_qty`. A row without prices is
a gap, and nothing is carried over it.

## Method

1. **Estimate.** Quotes of two exchanges never change at the same moments. The Hayashi-Yoshida covariance needs no common
   clock: it multiplies two price moves whenever their stretches of time overlap. Shift one exchange by each delay from
   -500 to 500 ms and keep the best match. [`leadlag.py`](leadlag.py) begins with an example to do by hand.
2. **Choose, then judge.** The first 60% of the time picks the leader and the delay. Only the last 40% is reported.
3. **Doubt.** Blocks of 30 seconds are drawn again and again for a range and a p-value. Holm's correction covers all
   pairs and coins. A lead is claimed only if p is below 5% and the whole range is above 20 ms.
4. **Use.** When the leader moves by 2 bps, trade the other exchange at its real bid or ask 200 ms later, close after
   one second, pay 10 bps for each trade. The fee is an assumption (`--fee-bps`).

All settings are constants that were fixed before any real data was seen.

## How often is it right?

200 seeds for each line, 30 minutes of quotes, three exchanges, so 600 pairs. True delays are random, up to 150 ms.

| Made-up market | True delay in its 95% range | True leads found | Wrong lead, when there is none |
|---|---|---|---|
| Same message rates | 98.5% | 43.5% | 0 of 200 seeds |
| 1, 5 and 20 looks a second (also in all below) | 97.8% | 32.3% | 0 of 200 |
| Fat tails | 98.0% | 31.0% | 0 of 200 |
| A price jump each minute | 96.3% | 24.5% | 0 of 200 |
| Tails and jumps | 96.5% | 29.7% | 1 of 200 |
| One exchange requotes only after 0.5 bps | **57.7%** | 44.3% | 1 of 200 |

The ranges are a little too wide in ordinary markets, and **wrong when an exchange requotes because its price moved**. The
last line hides how wrong: it includes the pair without that exchange. In the 242 judged pairs with it, the range held
the true delay in 24%, and the exchange looked 19 ms too early in the middle case. False leaders stay rare, because leads
up to 20 ms are not claimed. An exchange with a tick of 3 bps, or one that requotes after 1 bps, was always refused. Many
true leads are missed in 30 minutes, so "no lead shown" is weak evidence. A recording must last at least 25 minutes.

## What it cannot say

- **First here is not first there.** Receive times contain the path to us, so a "leader" may only be nearer. Where both
  exchanges send their own time, the study runs again on that. Then the path is gone, but the error of their clocks is
  not, and nobody tells us how large it is. Without that time the verdict stays "first here".
- **A lead is not a cause.** Both exchanges may follow a third one that was not recorded.
- **Quoting habits can look like a lead.** The method assumes that the moments of quotes do not depend on the price. An
  exchange that requotes only after a large move breaks that. Coarse ones are refused, and the table shows what is left.
- **One delay.** The range is for one fixed delay. If the other exchange catches up bit by bit, it can miss the average.
- **The trades are too kind.** They assume that the quote was still there, large enough, and that nobody reacts to us.
- **One recording is one day from one machine.** The ranges know nothing about other days.

## Files

[`fake.py`](fake.py) makes the quotes and counts how often the method is right. [`leadlag.py`](leadlag.py) is the method.
[`study.py`](study.py) has the trades, the CSV and the page.
