// node tests/browser/terminal-chart-rollover.cjs http://127.0.0.1:PORT
"use strict";

const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const start = Date.parse("2026-05-20T12:01:00Z");
  const { errors } = await mockMarkets(page, origin, start);
  await page.clock.setFixedTime(new Date(start));
  const connection = Promise.withResolvers();
  await page.routeWebSocket(/advanced-trade-ws\.coinbase\.com/, (socket) => {
    socket.onMessage((raw) => {
      if (JSON.parse(raw).channel === "market_trades") connection.resolve(socket);
    });
  });
  const find = (selector) => page.locator(selector);
  const chart = find("#chart");
  await page.goto(origin + "/?asset=BTC&venue=coinbase&minutes=1");
  await find('#chart[aria-label*="12:00 UTC"]').waitFor();
  const socket = await connection.promise;
  async function print(ms, price) {
    const now = new Date(start + ms);
    await page.clock.setFixedTime(now);
    const trade = {
      product_id: "BTC-USD",
      trade_id: String(ms),
      time: now.toISOString(),
      price: String(price),
      size: "1",
      side: "SELL",
    };
    socket.send(JSON.stringify({ channel: "market_trades", events: [{ type: "update", trades: [trade] }] }));
    await find("#prints .print")
      .first()
      .filter({ hasText: price.toLocaleString("en-US") })
      .waitFor();
  }
  await print(1000, 11000);
  await find('#chart[aria-label*="12:01 UTC"]').waitFor();
  await chart.press("Enter");
  await find("#candleMenu").waitFor();
  assert.equal(await find("#candlePrice").textContent(), "$11,000.00");
  // The tape advances while an open menu holds the exact displayed observation.
  await print(3000, 12000);
  await find("#candleReplay").click();
  await find("#replayStrip").waitFor();
  await find("#chartOptions").click();
  const [csv] = await Promise.all([page.waitForEvent("download"), find("#chartCSV").click()]);
  const lines = (await readFile(await csv.path(), "utf8")).trim().split(/\r?\n/);
  const last = lines.at(-1).split(",");
  assert.equal(last[lines[0].split(",").indexOf("close")], "11000");
  await find("#replayExit").click();
  await find('#chart[aria-label*="C 12,000"]').waitFor();

  await chart.press("ArrowLeft");
  await find('#chart[aria-label*="12:00 UTC"]').waitFor();
  await print(61000, 13000);
  await find("#range")
    .filter({ hasText: /12:02 UTC/ })
    .waitFor({ state: "attached" });
  await chart.press("Enter");
  assert.equal(await find("#candleTime").getAttribute("datetime"), new Date(start - 60000).toISOString());
  await page.keyboard.press("Escape");
  await chart.press("ArrowRight");
  await find('#chart[aria-label*="12:01 UTC"]').waitFor();
  assert.deepEqual(errors, []);
  console.log("Live rollover, frozen menu price, replay CSV and keyboard selection passed");
}
run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
