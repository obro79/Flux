// node tests/browser/terminal-chart-spread.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const now = Date.parse("2026-05-20T12:01:00Z");
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  const prices = { coinbase: 10000, kraken: 10010, bitstamp: 9995, bitfinex: 10002 };
  const requests = [];
  const firstBitstamp = Promise.withResolvers();
  const returningPeers = Promise.withResolvers();
  let reloadingDepth = false;
  await page.route(origin + "/api/history?*", async (route) => {
    const { venue, asset, minutes } = Object.fromEntries(new URL(route.request().url()).searchParams);
    // Let the shared fixture handle the independent 15-minute watchlist.
    if (asset !== "BTC" || minutes !== "1") return route.fallback();
    requests.push(venue);
    if (reloadingDepth && venue !== "kraken") await returningPeers.promise;
    const price = prices[venue];
    let bars = Array.from({ length: 180 }, (_, i) => ({
      time: now - (180 - i) * 60000,
      open: price,
      high: price,
      low: price,
      close: price,
      volume: 1,
    }));
    if (venue === "bitfinex") bars.splice(1, 1);
    if (venue === "bitstamp" && requests.filter((id) => id === venue).length === 1) {
      await firstBitstamp.promise;
      bars = []; // Valid HTTP response, unusable history.
    }
    await route.fulfill({ json: { venue, asset, minutes: 1, bars, asOf: now } });
  });

  const chart = page.locator("#chart");
  const toggle = page.locator("#spreadToggle");
  const notice = page.locator("#chartNotice");
  const query = () => new URL(page.url()).searchParams;
  const label = (text) => page.locator(`#chart[aria-label*="${text}"]`).waitFor();
  await page.goto(origin + "/?asset=BTC&venue=coinbase&minutes=1");
  await label("12:00 UTC");
  assert.deepEqual(requests, ["coinbase"]);
  await toggle.click();
  await notice.filter({ hasText: /Loading exchange history/ }).waitFor();
  await label("Kraken +10.0, Bitstamp unavailable, Bitfinex +2.0");
  assert.deepEqual([...requests].sort(), Object.keys(prices).sort());
  assert(query().get("studies").split(",").includes("spread"));
  firstBitstamp.resolve();
  await notice.filter({ hasText: /Exchange history delayed/ }).waitFor();
  await label("Kraken +10.0, Bitstamp unavailable, Bitfinex +2.0");

  // Re-entering comparison retries the failed peer without refetching good rows.
  await toggle.click();
  assert(!query().get("studies").split(",").includes("spread"));
  await toggle.click();
  await label("Kraken +10.0, Bitstamp −5.0, Bitfinex +2.0");
  assert.equal(await notice.textContent(), "");
  assert.deepEqual(requests.slice(4), ["bitstamp"]);

  const latest = await page.locator("#range").textContent();
  await chart.press("Home");
  await label("09:01 UTC");
  assert.notEqual(await page.locator("#range").textContent(), latest);
  await label("Bitfinex +2.0");
  await chart.press("ArrowRight");
  await label("09:02 UTC");
  await label("Bitfinex unavailable");
  const peers = page.locator("#candlePeers");
  await chart.press("Enter");
  await peers.waitFor();
  assert.deepEqual(await peers.locator("dd").allTextContents(), [
    "Close (USD)",
    "bps",
    "10,010.00",
    "+10.0",
    "9,995.00",
    "−5.0",
    "—",
    "—",
  ]);
  await page.keyboard.press("Escape");
  await chart.press("ArrowRight");
  await label("09:03 UTC");
  await label("Bitfinex +2.0");
  await chart.press("Enter");
  await peers.waitFor();
  assert.deepEqual((await peers.locator("dd").allTextContents()).slice(-2), ["10,002.00", "+2.0"]);
  await page.keyboard.press("Escape");
  await chart.press("End");
  await label("12:00 UTC");

  await page.locator('#venueRows tr[data-venue="kraken"] button').click();
  await label("vs Kraken in basis points: Coinbase −10.0");
  assert.equal(query().get("venue"), "kraken");
  assert(query().get("studies").split(",").includes("spread"));
  assert.equal(requests.length, 5, "the new primary already has cached comparison history");

  await page.locator('[data-view="depth"]').click();
  await chart.waitFor({ state: "hidden" });
  assert.equal(query().get("view"), "depth");
  reloadingDepth = true;
  await page.reload();
  await page.locator("#depthChart").waitFor();
  await page.waitForLoadState("networkidle");
  assert.deepEqual(requests.slice(5), ["kraken"], "a hidden spread must not request peer history");
  await page.locator('[data-view="price"]').click();
  await notice.filter({ hasText: /Loading exchange history/ }).waitFor();
  returningPeers.resolve();
  await label("vs Kraken in basis points: Coinbase −10.0, Bitstamp −15.0, Bitfinex −8.0");
  assert.equal(await toggle.getAttribute("aria-pressed"), "true");
  assert.deepEqual(requests.slice(6).sort(), ["bitfinex", "bitstamp", "coinbase"]);
  assert.deepEqual(errors, []);
  console.log("Spread requests, partial recovery, sparse candles, venue changes and depth navigation passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
