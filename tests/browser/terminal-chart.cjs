// node tests/browser/terminal-chart.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { mockMarkets, run } = require("./terminal-router.cjs");

const now = Date.parse("2026-05-20T12:01:00Z");
const day = 86400000;
async function setup(page, origin) {
  const { errors } = await mockMarkets(page, origin, now);
  await page.clock.setFixedTime(new Date(now));
  await page.route(origin + "/api/history?*", (route) => {
    const { venue, asset, minutes: value } = Object.fromEntries(new URL(route.request().url()).searchParams);
    const minutes = Number(value),
      step = minutes * 60000;
    const base = now - (now % step);
    const bars = Array.from({ length: 240 }, (_, i) => ({
      time: base - (239 - i) * step,
      open: 10000 + i,
      close: 10003 + i,
      high: 10006 + i,
      low: 9999 + i,
      volume: i + 1,
    }));
    return route.fulfill({ json: { venue, asset, minutes, bars, asOf: now } });
  });
  return errors;
}

async function exercise(page, origin) {
  const errors = await setup(page, origin);
  const find = (selector) => page.locator(selector);
  const chart = find("#chart");
  const label = (part) => find(`#chart[aria-label*="${part}"]`).waitFor();
  const params = () => new URL(page.url()).searchParams;
  const pick = async (kind) => {
    await find("#kindToggle").click();
    await find(`[data-kind="${kind}"]`).click();
    await label(kind === "heikin" ? "Heikin-Ashi" : " " + kind + " chart.");
    assert.equal(params().get("style"), kind);
  };
  async function download(button) {
    await find("#chartOptions").click();
    const [file] = await Promise.all([page.waitForEvent("download"), find(button).click()]);
    return readFile(await file.path());
  }
  async function rows() {
    const [header, ...records] = (await download("#chartCSV")).toString("utf8").trim().split(/\r?\n/);
    const keys = header.split(",");
    return records.map((row) => Object.fromEntries(row.split(",").map((cell, i) => [keys[i], cell])));
  }
  await page.goto(origin + "/?minutes=5&studies=volume,ema,rsi&ema=9");
  await label("EMA 9");
  for (const kind of ["area", "line", "bar", "candle", "heikin"]) await pick(kind);
  await find("#studies").press("Enter");
  await find('#studyPanel input[value="ema"]:focus').waitFor();
  await find('#studyPanel input[value="macd"]').check();
  assert(!(await find('#studyPanel input[value="rsi"]').isChecked()));
  const fast = find('[data-period="macdFast"]');
  await fast.fill("28");
  await find("#studyError").waitFor();
  assert(!params().has("macdFast"));
  await fast.press("Escape");
  assert.equal(await fast.inputValue(), "12");
  await fast.fill("7");
  await fast.press("Enter");
  await page.keyboard.press("Escape");
  await label("MACD 7 26 9");
  await find("#chartOptions").click();
  for (const selector of ['[data-scale="percent"]', '[data-display="grid"]', '[data-display="extremes"]'])
    await find(selector).click();
  await page.keyboard.press("Escape");
  await page.reload();
  await label("MACD 7 26 9");
  for (const key of ["grid", "extremes"]) assert.equal(params().get(key), "off");
  assert.equal(params().get("scale"), "percent");
  await chart.press("ArrowLeft");
  await label("11:55 UTC");
  await chart.press("Shift+F10");
  await find("#candleMenu").waitFor();
  const time = await find("#candleTime").getAttribute("datetime");
  assert.equal(time, "2026-05-20T11:55:00.000Z");
  await page.keyboard.press("Escape");
  await find("#chart:focus").waitFor();
  await chart.press("Enter");
  assert.equal(await find("#candleTime").getAttribute("datetime"), time);
  await find("#candleAnchor").click();
  const anchor = Date.parse(time);
  assert.equal(params().get("vwapStart"), String(anchor));
  await page.reload();
  await label("AVWAP");
  const data = await rows();
  assert(data.length > 10 && data.length < 240);
  assert.equal(data.at(-1).close, "10242");
  assert.equal(data.at(-1).heikin_close, "10241");
  assert.equal(data.at(-1).chart_style, "heikin");
  assert.equal(data.at(-3)["vwap_from_" + anchor], "");
  assert.equal(Number(data.at(-2)["vwap_from_" + anchor]), (10244 + 10237 + 10241) / 3);
  assert(data.at(-1).macd_signal_7_26_9 && Number.isFinite(Number(data.at(-1).macd_signal_7_26_9)));
  const png = await download("#chartImage");
  const box = await chart.boundingBox();
  assert.equal(png.readUInt32BE(0), 0x89504e47);
  assert.equal(png.readUInt32BE(16), Math.round(box.width));
  assert(png.readUInt32BE(20) > box.height);
  // Right-click the historical candle and inspect the exact frozen prefix.
  await chart.click({ button: "right", position: { x: Math.floor(box.width * 0.44), y: 110 } });
  const until = await find("#candleTime").getAttribute("datetime");
  await find("#candleReplay").click();
  await find("#replayStrip").waitFor();
  assert.equal(await find("#replayTime").getAttribute("datetime"), until);
  assert.equal(await find("#mode").textContent(), "Replay");
  assert(await find("#candleClock").isHidden());
  const frozen = await rows();
  assert.equal(frozen.at(-1).timestamp, until);
  assert(
    frozen.every((row) => row.timestamp <= until && row.replay === "true" && !row["vwap_from_" + anchor]),
  );
  await find("#replayRange").press("Home");
  assert.equal((await rows()).length, 1);
  await find("#replayNext").click();
  assert.equal((await rows()).length, 2);
  await find("#replayPlay").click();
  await page.waitForFunction(() => document.getElementById("replayRange").valueAsNumber > 2);
  await find("#replayPlay").click();
  await find("#replayRange").press("End");
  assert.equal(await find("#replayRange").inputValue(), "240");
  await find("#follow").click();
  assert(await find("#replayStrip").isHidden());
  await find('[data-minutes="1440"]').click();
  await label("1D ");
  assert(!params().has("vwapStart"), "Anchors belong to one market and interval");
  await find('[data-span="2160"]').click();
  assert.equal(params().get("range"), "2160");
  await page.reload();
  await label("2026-05-20 00:00 UTC");
  const days = await rows();
  assert.equal(days.length, 90);
  assert(days.every((row) => row.interval_minutes === "1440" && Date.parse(row.timestamp) % day === 0));
  await find("#chartOptions").click();
  await find("#chartIn").click();
  await page.keyboard.press("Escape");
  assert(!params().has("range"));
  assert.equal((await rows()).length, 72);
  assert.deepEqual(errors, []);

  for (const width of [320, 390]) {
    const phone = await page
      .context()
      .browser()
      .newPage({ viewport: { width, height: 844 }, isMobile: true, hasTouch: true, serviceWorkers: "block" });
    try {
      const issues = await setup(phone, origin);
      await phone.goto(origin + "/?minutes=1440&range=2160&studies=volume,rsi");
      const plot = phone.locator('#chart[aria-label*="2026-05-20"]');
      await plot.waitFor();
      await plot.tap({ position: { x: 80, y: 120 } });
      await phone.waitForFunction(() => !document.querySelector("#chart").ariaLabel.includes("2026-05-20"));
      const tapped = await phone.locator("#chart").getAttribute("aria-label");
      await phone.locator("#candleToggle").tap();
      const stamp = await phone.locator("#candleTime").getAttribute("datetime");
      assert(
        tapped.includes(stamp.slice(0, 10)) && !stamp.startsWith("2026-05-20"),
        [width, tapped, stamp].join(" | "),
      );
      await phone.locator("#candleReplay").tap();
      assert.equal(await phone.locator("#replayTime").getAttribute("datetime"), stamp);
      assert(await phone.evaluate(() => document.documentElement.scrollWidth === innerWidth));
      await phone.locator('[data-minutes="1"]').tap();
      assert(await phone.locator("#replayStrip").isHidden());
      assert.deepEqual(issues, []);
    } finally {
      await phone.close();
    }
  }
  console.log("Chart type, study settings, anchor, keyboard/touch replay, PNG/CSV and UTC day ranges passed");
}
run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
