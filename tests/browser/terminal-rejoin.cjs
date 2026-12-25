// Run against scripts/serve_site.mjs. The preview serves only local static files.
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { chromium } = require("playwright-core");

const minute = Date.parse("2026-05-20T12:00:00Z");
const market = { venue: "bitfinex", asset: "BTC" };
const subscribed = (chanId) => ({ event: "subscribed", channel: "trades", symbol: "tBTCUSD", chanId });

async function fixture(route) {
  const { pathname, searchParams } = new URL(route.request().url());
  if (pathname === "/api/quotes") {
    return route.fulfill({ json: { asOf: minute, quotes: [{ ...market, price: 60000, open: 59980 }] } });
  }
  if (pathname === "/api/history") {
    const minutes = Number(searchParams.get("minutes"));
    const bars = Array.from({ length: 30 }, (_, i) => ({
      time: minute - (29 - i) * minutes * 60000,
      open: 59980,
      high: 60000,
      low: 59970,
      close: 60000,
      volume: 1,
    }));
    return route.fulfill({ json: { ...Object.fromEntries(searchParams), minutes, asOf: minute, bars } });
  }
  if (pathname.startsWith("/api/")) return route.abort();
  return route.continue();
}

async function frozenCSV(page) {
  const [file] = await Promise.all([page.waitForEvent("download"), page.locator("#save").click()]);
  return readFile(await file.path(), "utf8");
}

async function exercise(browser, origin) {
  const page = await browser.newPage({ serviceWorkers: "block", viewport: { width: 1440, height: 920 } });
  const sockets = [];
  let offline = false;
  let snapshots = 0;
  const errors = [];
  page.setDefaultTimeout(8000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", (route) => {
    // Playwright can fulfill intercepted requests even in offline mode.
    // Fail both the server endpoint and the client-side exchange fallback.
    if (offline) return route.abort("internetdisconnected");
    const request = route.request();
    if (new URL(request.url()).origin === origin && request.method() === "GET") return fixture(route);
    errors.push("Unexpected request " + request.url());
    return route.abort();
  });
  await page.routeWebSocket(/.*/, (socket) => {
    socket.onMessage((raw) => {
      // A feed counts once it has answered.
      if (new URL(socket.url()).hostname !== "api-pub.bitfinex.com")
        return socket.send(JSON.stringify({ channel: "heartbeat" }));
      const { channel, symbol } = JSON.parse(raw);
      if (symbol !== "tBTCUSD") return;
      if (channel === "book") {
        const bid = 59990 + ++snapshots;
        socket.send(JSON.stringify({ event: "subscribed", channel, symbol, chanId: 10 }));
        socket.send(
          JSON.stringify([
            10,
            [
              [bid, 1, 1],
              [60010, 1, -1],
            ],
            1,
          ]),
        );
        return;
      }
      if (channel !== "trades") return;
      sockets.push(socket);
      socket.send(JSON.stringify(subscribed(sockets.length)));
    });
  });
  await page.clock.install({ time: new Date(minute + 10000) });
  // Hold the next quote paint while a cursor frame runs between ticks.
  await page.addInitScript(() => {
    const schedule = window.setInterval.bind(window);
    window.setInterval = (fn, ms, ...args) =>
      schedule(
        (...values) => {
          if (!window.holdQuotes || ms !== 280) fn(...values);
        },
        ms,
        ...args,
      );
  });
  await page.goto(origin + "/?venue=bitfinex&asset=BTC&minutes=1");

  const connection = (text) => page.locator("#connection").filter({ hasText: text }).waitFor();
  const send = (frame) => sockets.at(-1).send(JSON.stringify(frame));
  const print = (id, price) => send([id, "te", [100 + id, minute + id * 1000, 0.25, price]]);
  async function quote(mode, price) {
    await page.waitForFunction(
      ([state, value]) =>
        document.querySelector("#mode").textContent === state &&
        document.querySelector("#price").textContent === value,
      [mode, price],
    );
  }

  await connection("4/4 feeds");
  await page.locator("#price").filter({ hasText: "$60,000.00" }).waitFor();
  assert.equal(sockets.length, 1);
  print(1, 60001);
  await quote("Live", "$60,001.00");

  await sockets[0].close();
  await connection("3/4 feeds");
  await connection("4/4 feeds");
  // Let a full post-reconnect paint run while the old print is still under 30 seconds old.
  await page.clock.fastForward(1000);
  assert.equal(sockets.length, 2);
  await quote("Cached", "$60,001.00");
  // A replay and an earlier, distinct print must not revive the old quote.
  send([2, "te", [101, minute + 1000, 0.25, 60001]]);
  send([2, "te", [100, minute + 500, 0.25, 59999]]);
  await page.locator("#total").filter({ hasText: "2 trades" }).waitFor();
  await quote("Cached", "$60,001.00");
  await page.evaluate(() => {
    window.holdQuotes = true;
  });
  print(2, 60002);
  await page.locator("#chart").press("ArrowLeft");
  const pending = await page.evaluate(async () => {
    await new Promise(requestAnimationFrame);
    const pair = ["mode", "price"].map((id) => document.getElementById(id).textContent);
    window.holdQuotes = false;
    return pair;
  });
  assert.deepEqual(pending, ["Cached", "$60,001.00"]);
  await quote("Live", "$60,002.00");

  send({ event: "unsubscribed", chanId: 2 });
  await connection("Partial");
  await quote("Offline", "$60,002.00");
  send(subscribed(3));
  // A duplicate proves the channel is working, but is not a new last trade.
  send([3, "te", [102, minute + 2000, 0.25, 60002]]);
  await connection("4/4 feeds");
  await quote("Cached", "$60,002.00");
  assert.equal(await page.locator("#total").textContent(), "3 trades");
  print(3, 60003);
  await quote("Live", "$60,003.00");
  assert.equal(await page.locator("#total").textContent(), "4 trades");
  await page.locator("#health").click();
  assert.match(await page.locator("#quality").textContent(), /^2 duplicates · 0 ID conflicts/);
  assert.equal(sockets.length, 2, "Product recovery must reuse the existing Bitfinex socket");
  // Stop all feeds across a history refresh. Only the paused export should
  // stay frozen. Depth must clear, while the last good chart stays visible.
  await page.locator("#close").click();
  const bid = page.locator(".book-bids .book-level").first();
  await bid.filter({ hasText: "59,991" }).waitFor();
  await page.locator("#pause").click();
  const before = await frozenCSV(page);
  assert.equal(before.trimEnd().split("\n").length, 5);
  const prints = page.locator("#prints");
  const held = await prints.innerText();
  offline = true;
  await page.context().setOffline(true);
  await connection("Offline");
  await page.locator(".book-empty").filter({ hasText: "offline" }).waitFor();
  await page.clock.fastForward(67000);
  await page.locator("#retryHistory").waitFor();
  await quote("Offline", "$60,003.00");
  assert.equal(await page.locator(".book-level").count(), 0);
  assert(await page.locator("#readout b").first().isVisible());
  assert.equal(await prints.innerText(), held);

  offline = false;
  await page.context().setOffline(false);
  await connection("4/4 feeds");
  await bid.filter({ hasText: "59,992" }).waitFor();
  assert.equal(sockets.length, 3);
  send([3, "te", [104, minute + 76000, 0.25, 60004]]);
  await quote("Live", "$60,004.00");
  await page.locator("#retryHistory").click();
  await page.locator("#retryHistory").waitFor({ state: "hidden" });
  assert.equal(await page.locator("#total").innerText(), "5 trades");
  assert.equal(await frozenCSV(page), before);
  assert.equal(await prints.innerText(), held);
  await page.locator("#pause").click();
  await prints.locator(".print").first().filter({ hasText: "60,004.00" }).waitFor();
  console.log("Paused CSV survived a simulated outage, a new book and a new print");
  assert.deepEqual(errors, []);
  console.log("Silent reconnect retained the cached print and a rejoined Bitfinex trade cleared Partial");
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
