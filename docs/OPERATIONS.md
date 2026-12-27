# Running it on one host

Caddy publishes TCP 80 and 443. The API shares an edge network with Caddy and a private network with the pipeline. Only Caddy's fixed address can supply client IP and scheme headers, so keep Caddy directly internet-facing. Check that `172.30.254.0/29` is unused. If it overlaps a host or VPN route, change both the subnet and the `&caddy_ip` address before launch.

Ingestion publishes trades to Kafka. The `consumer` service builds candles, initializes the PostgreSQL schema and opens its metrics listener. `quotes` and `indicators` run independently and use Redis. Each has a second container, `consumer-2`, `quotes-2` and `indicators-2`, that takes half of the markets. Compose waits for that listener before starting the API, and for API readiness before starting Caddy. After startup, an unhealthy probe alone neither restarts a container nor removes it from Caddy.

## Before a release

- Use a dedicated host and a stable Compose project name, so upgrades reuse volumes. Never run development cleanup targets there.
- Point DNS at the host. Keep Kafka, PostgreSQL, Redis, Grafana and Prometheus private. The backend network assumes trusted workloads.
- Copy `.env.production.example` to `.env.production` with owner-only permissions. Set the domain, ACME email and unique passwords. The URL-encoded password in `DATABASE_URL` must match the PostgreSQL password. Editing the file does not rotate existing database or Grafana accounts.
- The API uses read-only database sessions. The consumer needs schema modification privileges. Synthetic trades are off by default. To opt in, enable the publisher and add `demo` to `SUPPORTED_EXCHANGES`.
- Save the previous release, image IDs, configuration and a tested off-host backup. Some image tags float, so pin tested digests. Watch disk, memory, logs and Kafka retention. A single broker and local volumes are a single point of failure.

## Start and verify

Run from the repository root with a recent Docker Engine and a Compose plugin that supports health check start intervals.

```sh
prod() { docker compose -f docker-compose.prod.yaml --env-file .env.production "$@"; }
prod config --quiet
make prod-up
prod ps -a
prod logs --tail=100 consumer consumer-2 quotes quotes-2 indicators indicators-2 api caddy
```

A disabled demo publisher exits successfully. Once TLS is up, run `make prod-smoke` on the host. It stops at the first transport error or non-200 status. Then check from an external client, with your domain. Expect three successes, HTTPS and WSS examples in the markets response, and a final 404.

```sh
base=https://api.example.com
curl -fsS "$base/health"
curl -fsS "$base/ready"
curl -fsS "$base/markets"
curl -sS -o /dev/null -w '%{http_code}\n' "$base/metrics"
```

Check that a liquid market's candle timestamps advance after a full minute plus grace, and that a WebSocket example from `/markets` receives updates.

## Upgrade to candles that say whether they are complete

The candle worker adds the columns and two small tables when it starts. Stop the old candle worker first. The API needs the new columns, so start the worker before it, as Compose does.

- The first start builds an index. Writers wait for it, longer the more rows there are. Readers wait only for the short step before it, which adds the columns.
- Rows from before the upgrade are not complete and get the reason `unchecked`. No later write changes them.
- The first minutes after the upgrade are marked `gap`, about five after the first record that the new worker reads. The old worker did not note what it had stored.
- An old worker must not run next to a new one. It would store candles that nothing may replace.
- Start all new workers before the new ingestion process. An old worker sends every watermark to the dead-letter topic.

To see what is marked:

```sql
SELECT exchange, product_id, timestamp, gap, late_trades, by_clock
FROM candles_1m WHERE gap OR late_trades > 0 OR by_clock ORDER BY timestamp DESC LIMIT 50;

SELECT * FROM feed_gaps ORDER BY lost_from DESC LIMIT 50;
```

## Triage

| Signal | First checks |
| --- | --- |
| Liveness fails or Caddy returns 502 | Service state, Caddy logs, API startup errors. |
| Readiness returns 503 | `checks` for Redis or PostgreSQL, connectivity, credentials, schema initialization. |
| Many candles have the reason `clock` | The exchange's watermarks stopped or come more than 30 seconds late: feed connection, Kafka publish duration, consumer lag. |
| Readiness passes but data is stale | Feed connections, Kafka publish duration, consumer lag, dead letters, candle flushes, WebSocket polling errors. Readiness does not test freshness. |

Prometheus uses three scrape jobs for eight targets. Configure external delivery for the [alert rules](../monitoring/alerts.yml) separately, and keep independent public probes.

## More workers

Copy the `consumer-2`, `quotes-2` or `indicators-2` service in the Compose file, give the copy the next `WORKER_NAME`, and add it to [Prometheus](../monitoring/prometheus.prod.yml). Do not use `--scale`: it gives every copy the same name, and they stop each other with an error that says so. Workers beyond the number of partitions stand by without work.

With `run.py`, set `WORKER_COPIES`. Prometheus looks for two copies, on ports 8002 and 8003.

## More partitions

Flux creates `market_trades` with `KAFKA_PARTITIONS` partitions, eight unless set. **A topic that already exists keeps the number it has**, and Flux only logs a warning if that is fewer. A topic from before this setting has one, so all but one worker of each group stand by.

Adding partitions moves markets to other partitions. If a minute is open at that moment, two workers each get a part of it. The first part to be stored stays, and the other is not added to it. The ingestion process notices the new partitions and marks these minutes `gap`, up to that of the newest trade it has sent, because its own clock can be behind. The demo publisher does not, and the workers can take five minutes to find a new partition. So stop the publishers and empty the pipeline first. No trades are collected in the meantime, and the minutes in which it stops and starts are marked, with the one before the stop.

1. Stop everything that publishes: `prod stop ingestion demo-fallback`.
2. Wait about six minutes. Without watermarks only the clock settles the last minute, five minutes after its end, and until then the candle workers hold their offsets back. `LAG` must be 0 in every row, because it counts the records of those minutes too:
   `prod exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --all-groups`
3. Stop all the workers: `prod stop consumer consumer-2 quotes quotes-2 indicators indicators-2`. **Wait at least 15 seconds.** A worker that comes back sooner gets its old partitions, and nobody reads the new ones until the workers notice and ask Kafka to share them out again.
4. `prod exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --alter --topic market_trades --partitions 8`
5. `make prod-up`, then run the command of step 2 again. Every partition must have a consumer.

The number of partitions can never be reduced.

## Rollback

Pause the rollout and keep the logs.

1. If the old release ran all workers in one consumer, first run `prod stop consumer-2 quotes quotes-2 indicators indicators-2` with the current Compose file, or they keep consuming partitions alongside it.
2. Restore the previous configuration and images under the same Compose project. Confirm schema compatibility before starting the old consumer.
3. A candle worker from before `complete` can run on the new schema. Its rows then count as `unchecked`. It cannot correct a candle that the new worker had stored but not settled. These stay `unfinished`. After the old worker has started, mark them for good, or they would count as complete after the next upgrade:

   ```sql
   UPDATE candles_1m SET gap = true FROM feed_state
   WHERE feed_state.exchange = candles_1m.exchange AND feed_state.kafka_partition = candles_1m.kafka_partition
     AND timestamp >= settled_to;
   ```
4. With a compatible schema and previous images tagged locally, run `prod up -d --no-build --pull never` and repeat the checks. Otherwise stop writers and validate a coordinated restore of database and Kafka offsets in isolation first.

Do not delete volumes or reset offsets blindly. The [recovery exercise](RECOVERY.md) is a disposable test.
