// Run against scripts/serve_site.mjs. No session requests reach a provider or the preview.
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { chromium } = require("playwright-core");

const widths = [320, 390, 768, 1024, 1440];

async function checkRecorded(page) {
  await page.locator('body[data-state="recorded"]').waitFor();
  assert.equal(await page.locator("#state").innerText(), "Recorded");
  assert.equal(await page.locator("#start").innerText(), "Start live run");
  assert(await page.locator("#example").isHidden());
  const prices = await page.locator("tbody#prices tr").allTextContents();
  const { sample } = await import("../../web/pipeline-example.mjs");
  assert.equal(prices.length, sample.markets.length);
  assert.equal(new Set(sample.markets.map((m) => m.asset)).size, 12);
  assert.equal(new Set(prices).size, prices.length);
  assert(
    prices.every((row) => /\d/.test(row)),
    "Every recorded market needs a price",
  );
  return prices;
}

async function checkDownload(page, source, lastSample) {
  const { history } = await import("../../web/pipeline-example.mjs");
  const { telemetryCSV } = await import("../../web/pipeline-export.mjs");
  const [download] = await Promise.all([page.waitForEvent("download"), page.locator("#metricsCSV").click()]);
  const recorded = source === "recorded";
  const start = recorded ? history[0][0] : lastSample.sampledAt;
  assert.equal(download.suggestedFilename(), `flux-kafka-${source}-${start}.csv`);
  const csv = await readFile(await download.path(), "utf8");
  const [header, finalRow] = telemetryCSV([lastSample]).trimEnd().split("\n");
  const rows = csv.trimEnd().split("\n");
  assert.equal(rows.shift(), header);
  assert.equal(rows.length, recorded ? 51 : 1);
  assert.equal(rows.pop(), finalRow);
  if (recorded) {
    const expected = history.map(([time, published, lag, trades]) =>
      [new Date(time).toISOString(), ...published, ...trades.flatMap((n, i) => [n, lag[i]])].join(","),
    );
    assert.deepEqual(rows, expected);
  }
}

async function checkChart(page, id) {
  const chart = page.locator("svg#" + id);
  const peer = page.locator(id === "rateChart" ? "#lagChart" : "#rateChart");
  assert(await chart.isVisible());
  assert.equal(await chart.getAttribute("role"), "slider");
  assert(await chart.getAttribute("aria-label"));
  assert(await chart.locator("path, polyline").count());
  const last = Number(await chart.getAttribute("aria-valuemax"));
  assert(last > 0, id + " must contain more than one sample");
  await chart.press("Home");
  assert.equal(await chart.getAttribute("aria-valuenow"), "0");
  const start = await chart.getAttribute("aria-valuetext");
  assert.match(start, /UTC/);
  // The first lag reading has no matching rate until a second counter sample arrives.
  if (id === "lagChart") assert.equal(await peer.locator("g text").count(), 0);
  await chart.press("ArrowRight");
  assert.equal(await chart.getAttribute("aria-valuenow"), "1");
  const current = await chart.getAttribute("aria-valuetext");
  assert.notEqual(current, start);
  const linked = await peer.locator("g text").textContent();
  assert.equal(linked.split(" UTC")[0], current.split(" UTC")[0]);
  assert.equal(await peer.getAttribute("aria-valuetext"), linked);
  await chart.press("End");
  assert.equal(await chart.getAttribute("aria-valuenow"), String(last));
  await chart.press("Escape");
  assert.equal(await peer.locator("g text").count(), 0);
}

async function checkColumns(page, section, views) {
  const panel = page.locator("#" + section);
  for (const [name, headings] of Object.entries(views)) {
    await panel.locator(`button[data-columns="${name}"]`).click();
    assert.equal(await panel.locator('button[aria-pressed="true"]').getAttribute("data-columns"), name);
    assert.deepEqual(await panel.locator("thead th:visible").allTextContents(), headings);
    assert.equal(
      await panel.locator("tbody tr:visible").first().locator(":scope > :visible").count(),
      headings.length,
    );
  }
}

async function checkFilter(page) {
  const { sample } = await import("../../web/pipeline-example.mjs");
  const filter = page.locator("#assetFilter");
  await filter.selectOption("BTC");
  assert(await page.locator("#expandPrices").isHidden());
  const rows = page.locator("#prices tr:visible");
  const expected = sample.markets.filter((market) => market.asset === "BTC-USD").length;
  assert.equal(await rows.count(), expected);
  assert.equal(await page.locator("#marketCount").textContent(), expected + " / 4 markets");
  assert.deepEqual(await rows.locator("a").allTextContents(), Array(expected).fill("BTC/USD"));
  await filter.selectOption("");
  assert.equal(await rows.count(), sample.markets.length);
}

async function checkPriceList(page) {
  const toggle = page.locator("#expandPrices");
  const list = page.locator("#snapshots .scroll");
  const names = page.locator("#prices td:first-child span");
  assert.deepEqual(
    new Set(await names.allInnerTexts()),
    new Set(["Coinbase", "Kraken", "Bitstamp", "Bitfinex"]),
  );
  assert(await names.evaluateAll((labels) => labels.every((el) => el.getBoundingClientRect().width > 1)));
  const overflows = () => list.evaluate((el) => el.scrollHeight > el.clientHeight + 1);
  assert(await overflows());
  await toggle.press("Enter");
  assert.equal(await toggle.getAttribute("aria-expanded"), "true");
  assert.equal(await overflows(), false);
  await toggle.press("Space");
  assert.equal(await toggle.getAttribute("aria-expanded"), "false");
  assert(await overflows());
  await list.focus();
  await page.keyboard.press("Tab");
  assert(await page.locator("#prices a").first().evaluate((el) => document.activeElement === el));
  await page.locator("#prices a").last().focus();
  assert(await list.evaluate((el) => el.scrollTop > 0));
}

async function checkLayouts(page) {
  await page.evaluate(() => document.fonts.ready.then(() => true));
  for (const width of widths) {
    await page.setViewportSize({ width, height: 900 });
    const content = await page.evaluate(async () => {
      await new Promise(requestAnimationFrame);
      await new Promise(requestAnimationFrame);
      return document.documentElement.scrollWidth;
    });
    assert(content <= width, "Pipeline at " + width + "px expands to " + content + "px");
    await checkRecorded(page);
    await checkChart(page, "rateChart");
    await checkChart(page, "lagChart");
    if (width <= 860) {
      await checkColumns(page, "groups", {
        timing: ["Group", "p95 est. (ms)", "Held", "Lag"],
        delivery: ["Group", "State", "Duplicates", "DLQ"],
        activity: ["Group", "Batches", "Trades", "Writes"],
      });
      await checkColumns(page, "snapshots", {
        indicators: ["Venue", "Product", "SMA 5", "RSI 14", "EMA 12"],
        quotes: ["Venue", "Product", "Price", "Last size"],
      });
      await checkPriceList(page);
    } else {
      assert.equal(await page.locator(".column-controls:visible").count(), 0);
      assert.equal(await page.locator("#groups thead th:visible").count(), 10);
      assert.equal(await page.locator("#snapshots thead th:visible").count(), 7);
    }
    await checkFilter(page);
  }
}

async function checkTopology(page) {
  const selected = page.locator('button[data-node][aria-pressed="true"]');
  assert.equal(await selected.getAttribute("data-node"), "kafka");
  const details = page.locator("#nodeDetail");
  const previous = await details.innerText();
  const postgres = page.locator('button[data-node="postgres"]');
  await postgres.click();
  assert.equal(await selected.getAttribute("data-node"), "postgres");
  assert(await details.isVisible());
  assert.notEqual(await details.innerText(), previous);
  await postgres.press("ArrowRight");
  const next = await page.locator("button[data-node]:focus").getAttribute("data-node");
  assert(next && next !== "postgres", "ArrowRight should move between pipeline stages");
  await page.keyboard.press("Enter");
  assert.equal(await selected.getAttribute("data-node"), next);
  assert.equal(await postgres.getAttribute("aria-pressed"), "false");
}

async function exercise(browser, origin) {
  const { sample } = await import("../../web/pipeline-example.mjs");
  const final = structuredClone(sample);
  final.markets[0].price = 123456.78;
  const doge = final.markets.find((m) => m.venue === "kraken" && m.asset === "DOGE-USD");
  doge.price = 0.0459178;
  doge.ema12 = 0.0459178111111;
  doge.sma5 = 0.04591789;
  Object.assign(final.candle, {
    venue: doge.venue,
    asset: doge.asset,
    open: 0.0459179,
    high: 0.0459179,
    low: 0.0459178,
    close: doge.price,
    vwap: 0.04591785,
  });
  final.sampledAt += 2000;
  final.workers[0].trades += 10;
  const messages = [
    [{ type: "connecting" }, { type: "error", code: "limit" }],
    [
      { type: "connecting" },
      { type: "session", shared: false, remaining: 180000 },
      { type: "sample", data: final },
      { type: "end" },
    ],
  ];
  const requests = [];
  const errors = [];
  const context = await browser.newContext({ serviceWorkers: "block" });
  try {
    await context.routeWebSocket(/.*/, (socket) => {
      errors.push("Unexpected WebSocket " + socket.url());
      return socket.close();
    });
    await context.route("**/*", (route) => {
      const request = route.request();
      const url = new URL(request.url());
      if (url.origin === origin && url.pathname === "/api/pipeline") {
        const reply = messages[requests.length];
        requests.push([request.method(), request.headers()["x-flux-run"]]);
        if (!reply) return route.abort();
        return route.fulfill({
          status: 200,
          contentType: "application/x-ndjson",
          body: reply.map((item) => JSON.stringify(item)).join("\n") + "\n",
        });
      }
      if (url.origin === origin && request.method() === "GET" && !url.pathname.startsWith("/api/")) {
        return route.continue();
      }
      errors.push("Unexpected request " + request.url());
      return route.abort();
    });

    const page = await context.newPage();
    page.setDefaultTimeout(8000);
    page.on("pageerror", (error) => errors.push(error.message));
    await page.goto(origin + "/pipeline.html");
    const recorded = await checkRecorded(page);
    await checkLayouts(page);
    await checkTopology(page);
    await checkDownload(page, "recorded", sample);
    assert.deepEqual(requests, [], "Recorded mode must not request a sandbox");

    await page.locator("#start").click();
    await page.locator('body[data-state="error"]').waitFor();
    assert.match(await page.locator("#runNote").innerText(), /limit/i);
    await page.locator("#example").click();
    assert.deepEqual(await checkRecorded(page), recorded);
    assert.deepEqual(requests, [["POST", "watch"]]);

    await page.locator("#start").click();
    await page
      .locator("#state")
      .filter({ hasText: /^Finished$/ })
      .waitFor();
    assert.equal(await page.locator("#timer").innerText(), "00:00");
    assert.match(await page.locator("#runNote").innerText(), /frozen/i);
    assert.equal(await page.locator("#prices tr").count(), final.markets.length);
    assert.match(await page.locator("#prices").innerText(), /123,456\.78/);
    const dogeRow = page
      .locator('#prices tr[data-symbol="DOGE"]')
      .filter({ has: page.locator('a[href*="venue=kraken"]') });
    assert.equal(await dogeRow.locator("td").nth(2).innerText(), "0.0459178");
    assert.equal(await dogeRow.locator("td").nth(4).innerText(), "0.0459179");
    assert.equal(await dogeRow.locator("td").nth(6).innerText(), "0.0459178");
    assert.equal(await page.locator('[data-candle="open"]').innerText(), "0.0459179");
    assert.equal(await page.locator('[data-candle="vwap"]').innerText(), "0.0459179");
    assert.equal(await page.locator('[data-candle="close"]').innerText(), "0.0459178");
    await checkDownload(page, "live", final);
    await page.locator("#example").click();
    assert.deepEqual(await checkRecorded(page), recorded);
    await checkDownload(page, "recorded", sample);
    assert.deepEqual(requests, [
      ["POST", "watch"],
      ["POST", "watch"],
    ]);

    // A run that never began has nothing to wait for and no store that is "Ready".
    for (const [status, note] of [[429, /limit/i], [503, /reach/i]]) {
      await page.route("**/api/pipeline", (route) => route.fulfill({ status }));
      await page.locator("#start").click();
      await page.locator('body[data-state="error"]').waitFor();
      assert.match(await page.locator("#runNote").innerText(), note);
      assert.equal(await page.locator("#updated").innerText(), "No samples");
      const empty = await page
        .locator(".plot")
        .evaluateAll((plots) => plots.map((plot) => getComputedStyle(plot, "::after").content));
      assert.deepEqual(empty, ['"No samples"', '"No samples"']);
      assert.equal(await page.locator('[data-node="postgres"] [data-value]').innerText(), "—");
    }
    assert.deepEqual(errors, []);
    console.log(
      "Pipeline CSV, linked charts, tables, keyboard controls, limits and final sample passed at",
      widths.join(", "),
      "px",
    );
  } finally {
    await context.close();
  }
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use a local preview URL",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    await exercise(browser, url.origin);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
