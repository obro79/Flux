# Operating Flux on one host

Caddy publishes TCP 80 and 443. The API shares an edge network with Caddy and a private network with the pipeline. Only Caddy’s fixed address can supply client IP and scheme headers. Keep Caddy directly internet-facing and check that `172.30.254.0/29` is unused. If it overlaps a host or VPN route, change both the subnet and the `&caddy_ip` address before launch.

Ingestion publishes exchange trades to Kafka. The `consumer` service runs the candle role, initializes the PostgreSQL schema and opens its metrics listener. The `quotes` and `indicators` services run independently and use Redis. Their group names and offsets stay the same as in combined mode. Compose waits for that listener before starting the API and waits for API readiness before starting Caddy. After startup, an unhealthy probe alone neither restarts a container nor removes it from Caddy.

## Before a release

- Use a dedicated production host and Compose project. Keep the project name stable across upgrades to reuse existing volumes. Never run development cleanup targets on this host.
- Point DNS at the host and allow inbound web traffic. Keep Kafka, PostgreSQL, Redis, Grafana and Prometheus private. The backend network assumes trusted workloads.
- For a first install, copy `.env.production.example` to `.env.production` with owner-only permissions. Set the domain, ACME email and unique passwords. Match the URL-encoded database password in `DATABASE_URL` to the PostgreSQL password. Changing the file alone does not rotate existing database or Grafana accounts.
- The API uses read-only database sessions with the configured database credentials. The consumer needs schema modification privileges. Synthetic trades are disabled by default. To opt in, enable the publisher and add `demo` to `SUPPORTED_EXCHANGES`.
- Save the previous release, exact image IDs, configuration and a tested off-host backup before changes. Some image tags float. Pin tested digests for reproducible deployments. Monitor host disk space, memory, container logs and Kafka retention. A single broker and local volumes leave a single point of failure.

## Operator commands

Run from the repository root with a recent Docker Engine and Compose plugin supporting health check start intervals. Validate configuration without printing resolved secrets.

```sh
prod() { docker compose -f docker-compose.prod.yaml --env-file .env.production "$@"; }
prod config --quiet
```

### First upgrade from the auto-committing consumer

The legacy `candle_builder` could commit Kafka offsets before PostgreSQL received the candle. Its shutdown hook could also write an unfinished minute. The new writer keeps the first row for each market and minute, so replay alone cannot correct a partial row. Plan a collection gap while publishers are paused.

1. With the **old** release and Compose project still active, run `prod stop ingestion demo-fallback` and pause any other publishers to `market_trades`. Leave the consumer running. Confirm each partition's end offset stops advancing.
2. Wait for the committed offsets of `candle_builder`, `raw_consumer` and `indicator_engine` to reach those ends. For the bundled broker, inspect each group with the following command, substituting its name.

   ```sh
   prod exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group candle_builder
   ```

3. Wait through the last trade's UTC minute plus the configured grace period (five seconds by default). Check the consumer logs and verify the final `candles_1m` timestamps, OHLC and volume for each active market against retained input. Zero lag alone cannot prove persistence.
4. If verification fails or the source records are unavailable, **stop the upgrade**. Otherwise run `prod stop consumer`, recheck rows and offsets, and save a PostgreSQL backup together with the partition ends, committed positions and retained input needed for recovery.
5. Switch to the new release under the same project. Run `prod config --quiet`, then `prod up -d --build consumer quotes indicators api`. Verify worker health, API readiness and unchanged group positions before using `make prod-up` below to resume the stack. Resume any external publishers and check the first complete minute.

If an upgrade already crossed an open minute, pause publishers and writers and preserve both states before repair. Reconstruct the affected minutes from retained records in isolation. Compare the rows and offsets before approving a targeted correction or coordinated rollback as described below. Record any unverifiable gap.

### Start and verify

For an approved deployment, start the stack and inspect service state. A disabled demo publisher exits successfully.

```sh
make prod-up
prod ps -a
prod logs --tail=100 consumer quotes indicators api caddy
```

Once TLS is available, run `make prod-smoke` from the deployment host. It reads the domain from the running Caddy container and stops at the first transport error or HTTP status other than 200.

From an external client, substitute the configured domain. Expect three successes, HTTPS and WSS examples in the markets response, and a final 404.

```sh
base=https://api.example.com
curl -fsS "$base/health"
curl -fsS "$base/ready"
curl -fsS "$base/markets"
curl -sS -o /dev/null -w '%{http_code}\n' "$base/metrics"
```

Check a liquid market for advancing candle timestamps after a full minute plus grace. Verify a WebSocket example from `/markets` receives updates.

## Triage and rollback

| Signal | First checks |
| --- | --- |
| Liveness fails or Caddy returns 502 | Check service state, Caddy logs and API startup errors. |
| Readiness returns 503 | Inspect `checks` for Redis or PostgreSQL failure. Check connectivity, credentials and consumer schema initialization. |
| Readiness passes but data is stale | Inspect feed connections, Kafka publish duration, consumer lag, dead letters, candle flushes and WebSocket polling errors. Readiness does not test data freshness. |

Prometheus uses three scrape jobs for five internal targets. The consumer job covers the candle, quote and indicator workers. Ingestion and the API each have their own job. Inspect [alert rules](../monitoring/alerts.yml) and configure external notification delivery separately. Check independent public probes even when scrapes succeed.

If a release fails, pause rollout and preserve logs.

1. Before restoring a release that combined all workers in one consumer, run `prod stop quotes indicators` with the current Compose file. Otherwise these services can keep consuming partitions alongside the old worker.
2. Restore the previous configuration and retained images under the same Compose project. Confirm schema compatibility before starting the old consumer.
3. With compatible schema and the previous images already tagged locally, run `prod up -d --no-build --pull never` and repeat the checks. For incompatible changes, stop writers and validate a coordinated restore of database state and Kafka offsets in isolation before switching traffic.

Avoid volume deletion or blind offset resets. See the [recovery exercise](RECOVERY.md) for a disposable test.
