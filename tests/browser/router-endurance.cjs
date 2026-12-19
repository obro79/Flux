// With a local preview, Chrome and playwright-core installed:
// node tests/browser/router-endurance.cjs http://127.0.0.1:4397 7200 [run.jsonl]
// JSONL goes to stdout unless a file is supplied (append). Use >=90s for a full cycle.
"use strict";
const assert = require("node:assert/strict");
const { appendFileSync } = require("node:fs");
const { setTimeout: wait } = require("node:timers/promises");
const { crc32 } = require("node:zlib");
const { mockMarkets, run } = require("./terminal-router.cjs");

const duration = Number(process.argv[3] ?? 600);
const log = process.argv[4];
const widths = [1440, 390, 1024, 360, 1280, 768, 320, 1366];
const counters = new Set([
  "LayoutCount", "JSHeapUsedSize", "JSHeapTotalSize", "Nodes", "Documents",
  "JSEventListeners", "RecalcStyleCount", "TaskDuration",
]);

function record(data) {
  const line = JSON.stringify({ at: new Date(), ...data });
  if (log) appendFileSync(log, line + "\n");
  else console.log(line);
}

function marketFeed(depth, stats) {
  // The fixture snapshots start Coinbase at sequence 0 and Bitfinex at 1.
  const sequences = new WeakMap();
  function send(id, build) {
    const socket = depth.get(id);
    assert(socket, "Missing depth socket for " + id);
    const next = (sequences.get(socket) ?? (id === "bitfinex" ? 1 : 0)) + 1;
    sequences.set(socket, next);
    socket.send(JSON.stringify(build(next)));
    stats.frames++;
  }

  return function pulse(paused) {
    const tick = stats.updates++;
    const step = tick % 64;
    const quantity = step % 5 === 0 ? 0 : step % 3 === 1 ? 1 : 2;
    const updates = [{ side: "offer", price_level: "10000", new_quantity: String(quantity) }];
    const events = [{ product_id: "BTC-USD", type: "update", updates }];
    send("coinbase", (sequence_num) => ({ channel: "l2_data", sequence_num, events }));
    if (tick % 3 === 0) {
      const qty = 4 + tick % 5;
      const asks = [{ price: 10003, qty }];
      const bids = [{ price: 9998, qty: 4 }];
      const data = [{ symbol: "BTC/USD", asks, bids, checksum: crc32("10003" + qty + "99984") }];
      send("kraken", () => ({ channel: "book", type: "update", data }));
    }
    if (tick % 5 === 0) {
      const microtimestamp = String(Date.now() * 1000);
      const data = { microtimestamp, asks: [["10009", String(4 + tick % 3)]], bids: [["9997", "4"]] };
      send("bitstamp", () => ({ event: "data", channel: "order_book_btcusd", data }));
    }
    if (!paused && tick % 2 === 0) send("bitfinex", (seq) => [7, [10010, 1, -(4 + tick % 5)], seq]);
  };
}

function sampleRouter() {
  const get = (id) => document.getElementById(id);
  const router = get("router");
  const rows = Array.from(get("routeRows").rows);
  const allocations = rows.map((row) => row.querySelector('[data-field="allocation"]').textContent.trim());
  return {
    state: get("routeState").textContent,
    policyReason: get("policyState").dataset.reason,
    allocation: allocations.reduce((sum, label) => sum + (label === "—" ? 0 : Number(label)), 0),
    allocations,
    width: innerWidth,
    overflow: Math.max(0, document.documentElement.scrollWidth - innerWidth, router.scrollWidth - router.clientWidth),
    longs: window.longs,
  };
}

async function exercise(page, origin) {
  const start = performance.now();
  const { depth, errors } = await mockMarkets(page, origin, Date.now());
  const find = (selector) => page.locator(selector);
  const live = (count) => find("#routeState").filter({ hasText: count + "/4 Live" }).waitFor();
  const client = await page.context().newCDPSession(page);
  await client.send("Performance.enable");
  await page.addInitScript(() => {
    const longs = window.longs = { count: 0, max: 0, total: 0 };
    new PerformanceObserver((list) => {
      for (const entry of list.getEntries()) {
        longs.count++;
        longs.total += entry.duration;
        longs.max = Math.max(longs.max, entry.duration);
      }
    }).observe({ type: "longtask", buffered: true });
  });
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });
  await page.goto(origin + "/?view=router&asset=BTC&size=3&fees=0,0,0,0&delays=250,250,250,250");
  await live(4);
  const stats = {
    frames: 0, updates: 0, snapshots: 0, freezes: 0, stale: 0, recoveries: 0,
    inspections: 0, runs: 0, layoutFailures: 0, checks: 0,
  };
  const epoch = performance.now();
  const elapsed = () => (performance.now() - epoch) / 1000;
  async function snap(reason) {
    const value = await page.evaluate(sampleRouter);
    const { metrics } = await client.send("Performance.getMetrics");
    const selected = metrics.filter((m) => counters.has(m.name)).map((m) => [m.name, m.value]);
    if (value.overflow > 0) {
      stats.layoutFailures++;
      errors.push("Horizontal overflow of " + value.overflow + "px at width " + value.width);
    }
    if (value.allocation !== 3) errors.push("Expected 3 BTC, got " + JSON.stringify(value.allocations));
    stats.snapshots++;
    record({ elapsed: elapsed(), reason, ...value, ...Object.fromEntries(selected), stats, errors });
    assert.deepEqual(errors, []);
  }

  async function closeSheet() {
    await page.keyboard.press("Escape");
    await find("#sheet").waitFor({ state: "hidden" });
  }

  const pulse = marketFeed(depth, stats);
  let paused = false;
  const timer = setInterval(() => {
    try {
      pulse(paused);
    } catch (error) {
      clearInterval(timer);
      errors.push(String(error));
    }
  }, 175);
  try {
    await snap("start");
    // Visit every scheduled second, even if a browser action crossed a boundary.
    // Only start an outage when there's time for both expiry and recovery.
    for (let second = 0; second < duration; second++) {
      await wait(Math.max(0, (second - elapsed()) * 1000));
      const phase = second % 90;
      const cycle = Math.floor(second / 90);
      if (phase === 6) {
        const width = widths[cycle % widths.length];
        await page.setViewportSize({ width, height: width < 500 ? 844 : 960 });
      }
      if (phase === 10) {
        const freeze = find("#routeFreeze");
        await freeze.click();
        await find("#routeState").filter({ hasText: "Frozen" }).waitFor();
        const rows = find("#routeRows");
        const held = await rows.innerText();
        await wait(750);
        assert.equal(await rows.innerText(), held);
        await freeze.click();
        await live(4);
        stats.freezes++;
      }
      if (phase === 17) {
        await find("#routeInspect").click();
        await find("#sheet[open] #routeLevels tbody tr").first().waitFor();
        await closeSheet();
        stats.inspections++;
      }
      if (phase === 24) {
        await find("#routeLatency").click();
        await find("#latencyRun").click();
        await find("#latencyState").filter({ hasText: /1 of 1 observed/i }).waitFor();
        await find("#latencyCSV:enabled").waitFor();
        await closeSheet();
        stats.runs++;
      }
      if (phase === 36 || phase === 41) {
        const policy = phase === 36 ? "price" : "aware";
        const selector = `[data-policy="${policy}"]`;
        await find(selector).click();
        await find(selector + '[aria-pressed="true"]').waitFor();
      }
      if (phase === 45 && second + 19 < duration) paused = true;
      if (phase === 56 && paused) {
        await live(3);
        stats.stale++;
        await snap("stale");
      }
      if (phase === 59) paused = false;
      if (phase === 64) {
        await live(4);
        stats.recoveries++;
      }
      if (second % 30 === 2) {
        await live(4);
        await snap("tick");
      }
      if (second % 300 === 89) {
        await client.send("HeapProfiler.collectGarbage");
        await snap("afterGC");
      }
      stats.checks++;
      assert.deepEqual(errors, []);
    }
    await wait(Math.max(0, (duration - elapsed()) * 1000));
    await live(4);
    clearInterval(timer);
    await client.send("HeapProfiler.collectGarbage");
    await snap("finish");
    assert.equal(stats.stale, stats.recoveries);
    record({ elapsed: elapsed(), stats, runTime: (performance.now() - start) / 1000, errors });
  } finally {
    clearInterval(timer);
  }
}

async function main() {
  assert(Number.isSafeInteger(duration) && duration > 0, "Expected a positive integer duration in seconds");
  // Playwright bounds locator waits. Also catch a hung CDP command or browser teardown.
  const watchdog = setTimeout(() => {
    record({ failure: "Endurance run exceeded duration plus 60 seconds" });
    process.exit(1);
  }, (duration + 60) * 1000);
  try {
    await run(exercise);
  } finally {
    clearTimeout(watchdog);
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
  record({ failure: error.stack });
});
