// node tests/browser/terminal-chart-tools.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const now = Date.parse("2026-05-20T12:01:00Z");
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  const bars = Array.from({ length: 120 }, (_, i) => ({
    time: now - (120 - i) * 60000,
    open: 9900 + i,
    high: 9910 + i,
    low: 9890 + i,
    close: 9905 + i,
    volume: i + 1,
  }));
  await page.route(origin + "/api/history?*", (route) => {
    const { venue, asset } = Object.fromEntries(new URL(route.request().url()).searchParams);
    return route.fulfill({ json: { venue, asset, minutes: 1, bars, asOf: now } });
  });
  const find = (selector) => page.locator(selector);
  const tool = (name) => find(`[data-tool="${name}"]`);
  const saved = (venue = "coinbase") =>
    page.evaluate((id) => JSON.parse(localStorage.getItem("flux:drawings:v1:" + id + ":BTC") ?? "[]"), venue);
  const ready = async () => {
    await find('#chart[aria-label*="12:00 UTC"]').waitFor();
    await page.evaluate(() => document.fonts.ready);
  };
  const chart = find("#chart");
  const click = (position) => chart.click({ position });
  async function drag(from, to) {
    const box = await chart.boundingBox();
    await page.mouse.move(box.x + from.x, box.y + from.y);
    await page.mouse.down();
    await page.mouse.move(box.x + to.x, box.y + to.y, { steps: 5 });
    await page.mouse.up();
  }
  async function draw(name, a, b) {
    await tool(name).click();
    const before = await saved();
    await click(a);
    if (b) {
      assert.deepEqual(await saved(), before, "An unfinished drawing should stay in memory");
      await click(b);
    }
    assert.equal((await saved()).at(-1).tool, name);
    assert(await tool("remove").isEnabled());
  }

  await page.goto(origin + "/?view=price&asset=BTC&venue=coinbase&minutes=1");
  await ready();
  const { width, height } = await chart.boundingBox();
  const point = (x, y) => ({ x: Math.round(width * x), y: Math.round(height * y) });
  const corner = point(0.31, 0.52);
  await draw("rect", point(0.12, 0.3), corner);
  const original = await saved();
  await drag(corner, point(0.36, 0.57));
  const edited = await saved();
  assert.deepEqual(edited[0].a, original[0].a);
  assert(edited[0].b.time > original[0].b.time && edited[0].b.price < original[0].b.price);
  await tool("undo").click();
  assert.deepEqual(await saved(), original);
  await tool("redo").click();
  assert.deepEqual(await saved(), edited);

  const start = point(0.42, 0.5);
  await draw("trend", start, point(0.59, 0.28));
  await draw("fib", point(0.62, 0.25), point(0.76, 0.63));
  const all = await saved();
  await click(start);
  await page.keyboard.press("Delete");
  assert.deepEqual(await saved(), [all[0], all[2]], "Delete should remove only the selected trend");
  await chart.press("Control+z");
  assert.deepEqual(await saved(), all);

  await tool("magnet").click();
  assert.equal(await tool("magnet").getAttribute("aria-pressed"), "true");
  await draw("level", point(0.75, 0.42));
  const complete = await saved();
  const { a, b } = complete.at(-1);
  const candle = bars.find((bar) => bar.time === a.time);
  assert(candle && [candle.open, candle.high, candle.low, candle.close].includes(a.price));
  assert.equal(b, null);

  // At the first candle the latest level is in the future. Neither a global
  // clear nor an undo of its creation should be able to remove it.
  await find("#barReplay").click();
  await find("#replayRange").press("Home");
  await find('[data-tool="undo"]:disabled').waitFor();
  assert.equal(await find("#replayRange").inputValue(), "1");
  assert(a.time > bars[0].time);
  assert(await tool("clear").isDisabled());
  assert(await tool("remove").isDisabled());
  await chart.press("Control+z");
  assert.deepEqual(await saved(), complete);
  await find("#replayExit").click();
  await find('[data-tool="clear"]:enabled').waitFor();

  await page.reload();
  await ready();
  assert(await tool("clear").isEnabled());
  assert(await tool("undo").isDisabled());
  assert.deepEqual(await saved(), complete);
  await click(start);
  await tool("remove").click();
  const remaining = [complete[0], complete[2], complete[3]];
  assert.deepEqual(await saved(), remaining, "Reloaded marks should still be editable");

  await find('#venueRows tr[data-venue="kraken"] button').click();
  await ready();
  assert(await tool("clear").isDisabled());
  await tool("level").click();
  await click(point(0.55, 0.41));
  const other = await saved("kraken");
  assert.equal(other.length, 1);
  assert.equal(other[0].tool, "level");
  await find('#venueRows tr[data-venue="coinbase"] button').click();
  await ready();
  assert.deepEqual(await saved(), remaining);
  await tool("clear").click();
  assert.deepEqual(await saved(), []);
  assert.deepEqual(await saved("kraken"), other);
  // Opening a tool from the keyboard transfers focus to the plot. Enter
  // places each endpoint without also opening the normal candle actions.
  await tool("trend").press("Enter");
  await find("#chart:focus").waitFor();
  await chart.press("ArrowLeft");
  await chart.press("Enter");
  await chart.press("ArrowLeft");
  await chart.press("ArrowUp");
  await chart.press("Enter");
  const [line] = await saved();
  assert.equal(line.tool, "trend");
  assert(line.b.time < line.a.time && line.b.price > line.a.price);
  assert(await find("#candleMenu").isHidden());
  await chart.press("Delete");
  assert.deepEqual(await saved(), []);
  await tool("rect").press("Enter");
  await chart.press("Enter");
  await chart.press("Escape");
  assert.deepEqual(await saved(), []);
  assert.equal(await tool("cursor").getAttribute("aria-pressed"), "true");
  assert.deepEqual(errors, []);
  console.log("Chart annotations, editing, snapping, replay guards and per-venue persistence passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
