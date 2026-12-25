// Run against scripts/serve_site.mjs. Only static files may reach the preview server.
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

const widths = [320, 375, 768, 820, 900, 1024, 1280, 1440];
const asOf = Date.parse("2026-05-20T12:01:00Z");
const prices = { BTC: 101234.56, ETH: 3456.78, SOL: 159.12 };
const quotes = ["coinbase", "kraken", "bitstamp", "bitfinex"].flatMap((venue, index) =>
  Object.entries(prices).map(([asset, value]) => {
    const price = value + index;
    return {
      venue,
      asset,
      price,
      bid: price - 0.01,
      ask: price + 0.01,
      open: price * 0.98,
      high: price * 1.02,
      low: price * 0.96,
      volume: 12345.67,
    };
  }),
);

function history(params) {
  const asset = params.get("asset");
  const venue = params.get("venue");
  const minutes = Number(params.get("minutes"));
  const step = minutes * 60000;
  const end = Math.floor(asOf / step) * step;
  const bars = Array.from({ length: 96 }, (_, i) => {
    const close = prices[asset] + i - 95;
    return {
      time: end - (95 - i) * step,
      open: close - 1,
      high: close + 1,
      low: close - 2,
      close,
      volume: i + 1,
    };
  });
  return { venue, asset, minutes, asOf, bars };
}

async function checkWidths(page, scenario) {
  await page.evaluate(() => document.fonts.ready.then(() => true));
  for (const width of widths) {
    await page.setViewportSize({ width, height: 900 });
    const layout = await page.evaluate(async () => {
      await new Promise(requestAnimationFrame);
      await new Promise(requestAnimationFrame);
      return { viewport: innerWidth, content: document.documentElement.scrollWidth };
    });
    assert.equal(layout.viewport, width);
    assert(layout.content <= width, scenario + " at " + width + "px expands to " + layout.content + "px");
  }
}

// With every exchange cut off, the page must say so instead of only waiting.
async function silent(browser, origin) {
  const context = await browser.newContext({ serviceWorkers: "block" });
  try {
    await context.routeWebSocket(/.*/, (socket) => socket.close());
    await context.route(
      (url) => url.origin !== origin || url.pathname.startsWith("/api/"),
      (route) => route.abort(),
    );
    const page = await context.newPage();
    await page.clock.install({ time: new Date(asOf) });
    await page.goto(origin + "/");
    assert(await page.locator("#introText").isVisible());
    await page.clock.runFor(12000);
    assert.match(await page.locator("#introSilent").innerText(), /No exchange is answering/);
    assert(await page.locator("#introText").isHidden());
    await page.locator("#intro a", { hasText: "Pipeline" }).click();
    await page.locator("#state", { hasText: "Recorded" }).waitFor();
    console.log("The notice for silent exchanges passed");
  } finally {
    await context.close();
  }
}

async function exercise(browser, origin, failed) {
  const context = await browser.newContext({ serviceWorkers: "block" });
  const scenario = failed ? "History unavailable" : "Snapshot";
  const errors = [];
  const sockets = new Set();
  const fallbacks = [];
  try {
    // Accept subscriptions silently, without connecting to a real WebSocket server.
    await context.routeWebSocket(/.*/, (socket) => {
      sockets.add(new URL(socket.url()).hostname);
      socket.onMessage(() => {});
    });
    await context.route("**/*", (route) => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) {
        fallbacks.push(url.pathname);
        return route.fulfill({ status: 503, headers: { "Access-Control-Allow-Origin": "*" }, json: {} });
      }
      if (url.pathname === "/api/quotes") return route.fulfill({ json: { quotes, asOf } });
      if (url.pathname === "/api/history") {
        if (failed) return route.fulfill({ status: 503, json: {} });
        return route.fulfill({ json: history(url.searchParams) });
      }
      if (url.pathname.startsWith("/api/")) return route.abort();
      return route.continue();
    });

    const page = await context.newPage();
    await page.clock.install({ time: new Date(asOf) });
    page.setDefaultTimeout(8000);
    page.on("pageerror", (error) => errors.push(error.message));
    const response = await page.goto(origin + "/?asset=BAD&venue=unknown&minutes=-1&style=bad");
    assert.equal(response.status(), 200);
    await page
      .locator("#mode")
      .filter({ hasText: /^Snapshot$/ })
      .waitFor();
    assert.equal(await page.locator("#symbol").textContent(), "BTC/USD");
    assert.equal(await page.locator("#origin").textContent(), "Coinbase");
    assert.equal(await page.locator('#intervals [aria-pressed="true"]').getAttribute("data-minutes"), "5");
    assert.equal(await page.locator('#style [aria-pressed="true"]').getAttribute("data-kind"), "candle");
    assert.equal(await page.locator("#price").textContent(), "$101,234.56");

    if (failed) {
      await page
        .locator("#placeholder")
        .filter({ hasText: /history unavailable/i })
        .waitFor();
      assert(
        fallbacks.some((path) => path.includes("/candles")),
        "Expected a failed direct history fallback",
      );
      assert.equal(await page.locator("#readout").textContent(), "");
      assert.equal(await page.locator("#range").textContent(), "UTC");
      assert.equal(await page.locator(".mini path").count(), 0);
    } else {
      await page.locator("#readout b").first().waitFor();
      assert(await page.locator("#placeholder").isHidden());
      assert.match(await page.locator("#range").textContent(), /12:00 UTC$/);
    }

    // Quotes arrived, so the page still introduces the project.
    await page.clock.runFor(12000);
    assert(await page.locator("#introText").isVisible());
    assert(await page.locator("#introSilent").isHidden());

    await checkWidths(page, scenario);
    assert.equal(sockets.size, 4);
    assert.equal(await page.locator("#prints .print").count(), 0);
    // The sockets opened and never answered, so none of them counts as a feed.
    assert.equal(await page.locator("#connection").textContent(), "0/4 feeds");
    assert.match(await page.locator("#prints").textContent(), /no exchange connected/i);
    for (const id of ["pause", "capture", "quickCapture", "save"]) {
      assert(await page.locator("#" + id).isDisabled(), id + " should be disabled without trades");
    }
    await page.locator("#pair").click();
    await page.locator('#sheet .choice[data-asset="ETH"]').click();
    const link = new URL(page.url());
    assert.equal(link.searchParams.get("asset"), "ETH");
    assert.equal(link.searchParams.get("venue"), "coinbase");
    assert.equal(link.searchParams.get("studies"), "volume");
    assert.equal(await page.locator("#price").textContent(), "$3,456.78");
    assert.deepEqual(errors, []);
    console.log(scenario, "passed at", widths.join(", "), "px");
  } finally {
    await context.close();
  }
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(
    url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname),
    "Use the local preview URL",
  );
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    for (const failed of [false, true]) await exercise(browser, url.origin, failed);
    await silent(browser, url.origin);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
