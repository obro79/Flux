// node tests/browser/terminal-chart-range.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

const now = Date.parse("2026-05-20T12:01:00Z");
const day = 86400000;
const timestamp = (i) => now - (now % day) - (119 - i) * day;
const iso = (i) => new Date(timestamp(i)).toISOString();

// The visible window starts at 30. The larger crash at 2 and the wicks
// at 95 and 115 must not affect the close-to-close drawdown.
const bars = Array.from({ length: 120 }, (_, i) => {
  let close = 10000 + i;
  if (i === 2) close = 30000;
  if (i >= 100) close = i <= 110 ? 12000 - (i - 100) * 300 : 9000 + (i - 110) * 200;
  const open = i === 30 ? 10000 : close - 10;
  return {
    time: timestamp(i),
    open,
    close,
    volume: i + 1,
    high: i === 95 ? 18000 : close + 50,
    low: i === 115 ? 5000 : open - 20,
  };
});

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.route(origin + "/api/history?*", (route) => {
    const { venue, asset, minutes } = Object.fromEntries(new URL(route.request().url()).searchParams);
    return route.fulfill({ json: { venue, asset, minutes: Number(minutes), bars, asOf: now } });
  });
  const find = (selector) => page.locator(selector);
  const summary = find("#sheet[open] #rangeSummary");
  const stat = (name) => summary.locator(`[data-stat="${name}"]`);
  const peak = find("#sheet #replayPeak");
  async function open(menu = false) {
    if (menu) await find("#chartOptions").click();
    await find(menu ? "#chartStats" : "#rangeStats").click();
    await summary.waitFor();
  }
  async function escape() {
    await page.keyboard.press("Escape");
    await find("#sheet").waitFor({ state: "hidden" });
  }
  async function fullRange() {
    assert.equal(await stat("count").innerText(), "90");
    assert.match(await stat("change").innerText(), /^\+8(?:\.0+)?%$/);
    assert.match(await stat("drawdown").innerText(), /^[-−]25(?:\.0+)?%$/);
    assert.equal(await summary.locator('time[data-stat="peak"]').getAttribute("datetime"), iso(100));
    assert.equal(await summary.locator('time[data-stat="trough"]').getAttribute("datetime"), iso(110));
    assert(await peak.isEnabled());
    const glyph = await peak.locator("svg").boundingBox();
    assert(glyph.width <= 20 && glyph.height <= 20, "Replay glyph must fit inside its button");
  }

  await page.goto(origin + "/?asset=BTC&minutes=1440&range=2160&style=heikin");
  await find('#chart[aria-label*="Heikin-Ashi"][aria-label*="2026-05-20"]').waitFor();
  await open();
  await fullRange();
  await escape();

  await page.setViewportSize({ width: 320, height: 844 });
  await open(true);
  await fullRange();
  assert(
    await find("#sheet").evaluate((el) => el.scrollWidth <= el.clientWidth),
    "Range dialog overflows at 320px",
  );
  await peak.click();
  await find("#sheet").waitFor({ state: "hidden" });
  await find("#replayStrip").waitFor();
  assert.equal(await find("#replayTime").getAttribute("datetime"), iso(100));

  // The 90 bars ending at the peak contain no decline. The later trough
  // must disappear even though it remains in the frozen replay timeline.
  await open(true);
  assert.equal(await stat("count").innerText(), "90");
  assert.equal(await peak.count(), 0);
  await escape();
  await find("#replayRange").press("Home");
  assert.equal(await find("#replayTime").getAttribute("datetime"), iso(0));
  await open(true);
  assert.equal(await stat("count").innerText(), "1");
  assert.equal(await peak.count(), 0);
  await escape();
  assert.deepEqual(errors, []);
  console.log("Raw 90-day range, drawdown, mobile dialog and replay cutoffs passed on Heikin-Ashi");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
