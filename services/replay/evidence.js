"use strict";

// Render only recorded test results, independent of imported user files.
function renderEvidence(evidence) {
  renderQuoteRuntime(evidence.quoteCache);
  renderQuoteSample(evidence.quoteStudy);
  const { engine: e, websocket: w, recovery: r, indicators: a, native, snapshots, isolation } = evidence;
  const stopped = isolation.during_indicator_stop;
  const steps = [
    [
      "Buffer",
      "Position " + r.before_sigkill.position + " · Committed " + r.before_sigkill.committed,
      "Trades A and B sit in the open minute. The test stops the worker with SIGKILL before any row reaches PostgreSQL.",
    ],
    [
      "Restart",
      "Position " + r.replay.position + " · Committed " + r.replay.committed,
      "A fresh process resumes at offset zero. It rebuilds the same two trade IDs from Kafka before reading new input.",
    ],
    [
      "Redeliver",
      "A + B + B + C + D → 4 unique trades",
      "B arrives twice. C arrives after B but has an earlier event time. Flux ignores the duplicate and uses event time to order the candle.",
    ],
    [
      "Write",
      "Position " + r.before_second_sigkill.position + " · Committed " + r.before_second_sigkill.committed,
      "PostgreSQL has saved one candle. The second SIGKILL lands before the Kafka commit. The database row survives.",
    ],
    [
      "Recover",
      "Committed " + r.final.committed + " · Volume " + r.candle.volume + " · VWAP " + r.candle.vwap,
      "A third process replayed all six records. PostgreSQL still held one identical candle. Kafka offset 5 protects the next minute.",
    ],
  ];
  steps.forEach(([name, stat, description], i) => {
    const b = label("button", i + 1 + ". " + name);
    b.onclick = () => {
      toggleGroup("stages", i);
      $("stageInfo").replaceChildren(label("strong", stat), description);
    };
    $("stages").append(b);
  });
  $("stages").firstChild.click();
  const factor = a.sma.find((s) => s.window === 2000);
  const lastWindow = w.windows.at(-1);
  const micros = (ns) => format(ns / 1000, 2) + " µs";
  const results = [
    [
      format(Math.round(e.median_events_per_second)) + " / s",
      "Median engine throughput",
      "One million synthetic trade events",
      `${e.runs} runs on Python ${e.machine.python} (${e.machine.cpu}). All ${e.candles_verified_per_run} candles per run ` +
        `matched a batch calculation within tolerance. ${format(e.counts.duplicate)} duplicates and ` +
        `${format(e.counts.late)} late trades per run. Sampled p99 update time was ${e.add_trade_us.p99} µs. ` +
        "Excludes parsing, Kafka, network and storage.",
      "uv run python -m scripts.benchmark --events 1000000 --runs 3",
    ],
    [
      format(native.speedup, 2) + "×",
      "Faster indicator updates",
      "Python with Rust rolling statistics",
      `All ten indicators took ${micros(native.median_ns.rust)} per trade with Rust and ` +
        `${micros(native.median_ns.python)} with Python alone. Median of ${native.runs} runs. ` +
        `Both versions agreed within tolerance on ${format(native.verified_trades)} synthetic prices. ` +
        "The timer excludes Kafka, Redis and network calls.",
      "uv run --with ./native python -m scripts.benchmark_native",
    ],
    [
      r.replayed_offsets.length + " offsets",
      "Replayed after two crashes",
      "One durable candle, four unique trades",
      "The first worker stopped with trades in memory. The second stopped after the PostgreSQL write and before the Kafka commit. The third replayed the six records and left one unchanged candle with VWAP " +
        r.candle.vwap +
        ".",
      "python -m scripts.recovery_smoke --after-write --help",
    ],
    [
      snapshots.skipped.raw.committed - snapshots.initial.raw.committed + " skipped",
      "One repeat and one ID conflict",
      "Redis stayed unchanged as Kafka advanced",
      "A repeated price and a conflicting update for the same trade ID arrived together. Both groups moved from offset 2 to 4 without another write. Price stayed at " +
        snapshots.skipped.price +
        " and the moving average at " +
        snapshots.skipped.sma_5 +
        ".",
      "python -m scripts.snapshot_smoke --help",
    ],
    [
      stopped.pause_seconds + " s",
      "Indicator worker pause",
      "Quotes and candles kept moving",
      "Counters sampled before shutdown and after the pause increased by " +
        stopped.new_quotes +
        " new quotes and " +
        stopped.accepted_candle_trades +
        " accepted trades. The API reported ready. " +
        "After restart, the test read candle history for " +
        isolation.markets.length +
        " markets on four public feeds. This local experiment includes shutdown time.",
      "docs/TELEMETRY.md · Worker isolation experiment",
    ],
    [
      format(w.delivered) + " / " + format(w.clients),
      "Clients received the update",
      "One Redis poller for one market",
      `One price change reached every WebSocket client on localhost. The API recorded ${lastWindow.reads} reads ` +
        `in ${lastWindow.seconds} s at full load. No pollers remained after disconnect.`,
      "uv run python -m scripts.websocket_smoke --clients 1000",
    ],
    [
      format(factor.rescan_over_adaptive, 1) + "×",
      "Speedup at 2,000 prices",
      "Moving average update cost",
      "Compared with summing the full window on each trade. At five prices, the old and new implementations measured " +
        `${format(a.sma[0].rescan_median_ns, 1)} and ${format(a.sma[0].adaptive_median_ns, 1)} ns per update. ` +
        "The default window gets no speedup.",
      "uv run python -m scripts.benchmark_indicators",
    ],
  ];
  for (const [value, unit, name, detail, cmd] of results) {
    const article = label("article", ""),
      metric = label("div", ""),
      description = label("div", "");
    metric.append(label("strong", value), label("small", unit));
    description.append(label("h2", name), label("p", detail), label("code", cmd));
    article.append(metric, description);
    $("evidence").append(article);
  }
}
