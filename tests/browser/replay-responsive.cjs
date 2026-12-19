// node tests/browser/replay-responsive.cjs <local site URL or standalone sample report path>
"use strict";
const assert = require("node:assert/strict");
const { pathToFileURL } = require("node:url");
const { chromium } = require("playwright-core");

async function exercise(page, url) {
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.setDefaultTimeout(6000);
  const find = (selector) => page.locator(selector);
  const position = async () => Number(await find("#seek").inputValue());
  const chart = find("#chart");
  await page.goto(url.href);
  await page.evaluate(() => document.fonts.ready);
  const start = await position();
  await chart.press("ArrowLeft");
  await chart.press("ArrowLeft");
  const inspected = await find("#tip").innerText();
  await page.setViewportSize({ width: 320, height: 640 });
  await page.waitForFunction(() => {
    const chart = document.getElementById("chart");
    return chart.width === Math.round(chart.clientWidth * devicePixelRatio);
  });
  assert.equal(await find("#tip").innerText(), inspected);
  assert(await find("#tip").isVisible());
  await chart.press("Enter");
  assert((await position()) < start);

  await chart.scrollIntoViewIfNeeded();
  const { x, y } = await chart.boundingBox();
  const pointer = (type, offset) => chart.dispatchEvent(type, {
    pointerType: "touch", clientX: x + offset, clientY: y + 60,
  });
  const before = await position();
  await pointer("pointerdown", 12);
  await pointer("pointermove", 72);
  await pointer("pointerup", 72);
  await pointer("pointerleave", 72);
  await chart.dispatchEvent("click", { clientX: x + 72, clientY: y + 60 });
  await find("#tip").waitFor();
  assert.equal(await position(), before);
  await page.touchscreen.tap(x + 24, y + 60);
  assert((await position()) < before);

  await find("#play").click();
  await find("#tape").dispatchEvent("wheel", { deltaY: 80 });
  await find('#play[aria-label="Play"]').waitFor();
  await find('[data-page="audit"]').click();
  await find('[data-filter="all"]').click();
  const active = find('#minuteStrip [aria-current="true"]');
  await page.waitForFunction(() => document.querySelectorAll("#minuteStrip button").length > 1);
  assert((await active.boundingBox()).width >= 24);
  await find("#auditRows").evaluate((node) => { node.scrollTop = node.scrollHeight; });
  await find("#nextPage").click();
  const selected = find('#auditRows [aria-pressed="true"]');
  assert(await selected.evaluate((node) => {
    const row = node.getBoundingClientRect(), box = node.parentElement.getBoundingClientRect();
    return row.top >= box.top - 1 && row.bottom <= box.bottom + 1;
  }));
  const containsNinth = () => active.evaluate((node) => +node.dataset.from <= 8 && +node.dataset.to > 8);
  assert(await containsNinth());
  const count = await find("#minuteStrip button").count();
  await page.setViewportSize({ width: 1280, height: 840 });
  await page.waitForFunction((n) => document.querySelectorAll("#minuteStrip button").length > n, count);
  assert(await containsNinth());
  const target = await active.boundingBox();
  assert(target.width >= 24 && target.height >= 24);

  const scope = await find("#scope").textContent();
  await find("#actualGrace").fill("");
  const reference = require.resolve("../../examples/check/reference.csv");
  await find("#attachFile").setInputFiles(reference);
  await find("#auditError:not(:empty)").waitFor();
  assert(await find("#attach").isVisible());
  assert.equal(await find("#scope").textContent(), scope);
  await find("#actualGrace").fill("5");
  await find("#attachFile").setInputFiles(reference);
  await find("#fileTarget").waitFor();
  assert.match(await find("#scope").textContent(), /reference\.csv/);

  await page.setViewportSize({ width: 320, height: 380 });
  await find("#own").click();
  await find("#csv summary").click();
  await find("#tradesFile").setInputFiles({ name: "empty.csv", mimeType: "text/csv", buffer: Buffer.alloc(0) });
  await find("#importRun").click();
  await find("#importError:not(:empty)").waitFor();
  assert(await find("#importError").evaluate((node) => {
    const error = node.getBoundingClientRect(), dialog = node.closest("dialog").getBoundingClientRect();
    return error.top >= dialog.top && error.bottom <= dialog.bottom;
  }));
  assert.deepEqual(errors, []);
  console.log("Replay resize, touch, tape, Compare paging, reference validation and CSV errors passed");
}

async function main() {
  const target = process.argv[2] || "flux-replay.html";
  const url = /^https?:/.test(target) ? new URL("/lab.html", target) : pathToFileURL(target);
  assert(url.protocol === "file:" || ["localhost", "127.0.0.1"].includes(url.hostname));
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({ hasTouch: true, viewport: { width: 1280, height: 840 } });
    await exercise(page, url);
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
