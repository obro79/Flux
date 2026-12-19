# Coverage across 48 USD spot markets

On December 18, 2026, all **48 venue–asset pairs** acknowledged trade and depth subscriptions and returned a two-sided order book. The public feed check saw trades on **28 pairs**. A separate private Kafka run produced Redis prices for **37 pairs**.

Both checks used 12 USD pairs on each of four exchanges. The [browser catalog](../web/catalog.mjs) and [pipeline products](../services/products.py) define the configured universe. The [recorded results](results/markets-48.json) include counts by asset and venue.

| Venue | Trade acks | Depth acks | Valid books | Pairs with trades | Trade callbacks | Pairs with Redis prices | Kafka batches |
|---|---:|---:|---:|---:|---:|---:|---:|
| Coinbase | 12 | 12 | 12 | 10 | 514 | 12 | 1,568 |
| Kraken | 12 | 12 | 12 | 8 | 66 | 9 | 162 |
| Bitstamp | 12 | 12 | 12 | 7 | 40 | 9 | 139 |
| Bitfinex | 12 | 12 | 12 | 3 | 4 | 7 | 46 |
| **Total** | **48** | **48** | **48** | **28** | **624** | **37** | **1,915** |

## Public WebSocket check

**04:34:28.156–04:35:03.123 UTC · 34.967 seconds.** The [Node probe](../tests/browser/coverage-live.cjs) ran the browser feed adapters against public exchange WebSockets. It kept trade subscriptions open while checking one book at a time per venue. Each book needed bids and asks with the best bid below the best ask.

Callbacks count live trade events before downstream deduplication. A zero means no trade arrived during the check. The probe verified the adapters independently of the rendered UI. To repeat the public check with network access, run `node tests/browser/coverage-live.cjs --live` from the repository root using Node 24. Counts will vary.

## Private Kafka validation

**04:33:39.663–04:36:31.858 UTC · 82 samples over 172.195 seconds.** The [isolated stack](../services/observatory/launch.py) had a three-minute session limit. The window above spans its first and last samples, including startup. The final counters showed **1,915 acknowledged batches** and **3,021 accepted trades per group**, averaging **11.12 batches/s** and **17.54 trades/s** over that window. Each group processed the same input. These rates describe observed market activity and do not estimate maximum capacity.

| Consumer | Final writes | Last fetch lag | Peak sampled lag | Last pinned offsets |
|---|---:|---:|---:|---:|
| Candles | 87 PostgreSQL candle writes | 0 | 1 | 380 |
| Quotes | 3,828 Redis key writes | 0 | 1 | 0 |
| Indicators | 15,965 Redis key writes | 1 | 1 | 0 |

The [sampler](../services/observatory/sample.py) reported 79 non-null lag readings per group. Lag measures records behind the broker end at sampling time. Brief spikes can fall between readings. The candle worker kept 380 processed offsets uncommitted for replay of open minutes. No group reported dead letters.

The [output probe](../services/observatory/outputs.py) found positive Redis prices for 37 distinct venue–asset pairs across all samples, covering every asset at least once. These prices establish downstream activity. They cannot verify subscription acknowledgements or the completeness of the trade stream. This private run makes no claim about current public deployment coverage.

## Check the counts offline

From the repository root, sum the first five data columns from the public probe and the last two from the private run.

```sh
python3 - <<'PY'
import json
from pathlib import Path

data = json.loads(Path("docs/results/markets-48.json").read_text())
run = data["privatePipeline"]
for venue, probe in data["browserAdapters"]["venues"].items():
    counts = probe["tradeCallbacks"].values()
    output = run["venues"][venue]
    print(venue, probe["tradeAck"], probe["bookAck"], probe["book"],
          sum(n > 0 for n in counts), sum(counts),
          len(output["assetsWithRedisPrice"]), output["publishedBatches"])
seconds = run["elapsedMs"] / 1000
for role, worker in run["workers"].items():
    print(role, round(worker["consumed"] / seconds, 2), round(worker["trades"] / seconds, 2))
PY
```
