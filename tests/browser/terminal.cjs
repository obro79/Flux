// Usage: NODE_PATH=... node tests/browser/terminal.cjs http://127.0.0.1:4173/
const assert = require("node:assert/strict");
const path = require("node:path");
const { chromium } = require("playwright-core");

async function waitForTape(page) {
  await page.locator("#prints .print").first().waitFor({ timeout: 45000 });
  await page.locator("#capture:enabled").waitFor();
}

async function waitForHistory(page) {
  // Live buckets alone can paint a price and even straddle a minute boundary.
  await page.waitForFunction(
    () => {
      const range = document.querySelector("#range")?.textContent || "";
      const [first, last] = range.replace(/ UTC$/, "").split(" – ");
      if (!last || document.querySelectorAll("#readout b").length < 4) return false;
      const year = new Date().getUTCFullYear();
      const stamp = (y, value) => Date.parse(y + "-" + value.replace(" ", "T") + ":00Z");
      const start = stamp(first > last ? year - 1 : year, first);
      const end = stamp(year, last);
      return end - start >= 3 * 60000;
    },
    null,
    { timeout: 35000 },
  );
}

async function fits(page) {
  await page.evaluate(() => document.fonts.ready.then(() => true));
  const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
  assert(overflow <= 0, "Page overflows by " + overflow + "px at " + page.url());
}

async function screenshot(page, name) {
  if (process.env.FLUX_SCREENSHOTS) {
    await page.screenshot({
      path: path.join(process.env.FLUX_SCREENSHOTS, name + "-" + page.viewportSize().width + ".png"),
      fullPage: true,
      animations: "disabled",
    });
  }
}

async function selectAsset(page, asset) {
  const tab = page.locator('.mobile-views [data-panel="watch"]');
  if (await tab.isVisible()) await tab.click();
  const button = '#assets .watch-button[data-asset="' + asset + '"]';
  await page.locator(button).click();
  await page.locator(button + '[aria-pressed="true"]').waitFor();
  assert.match(await page.locator("#symbol").innerText(), new RegExp("^" + asset));
}

async function selectVenue(page, venue) {
  const row = '#venueRows tr[data-venue="' + venue + '"]';
  await page.locator(row + " button").click();
  await page.locator(row + '[aria-current="true"]').waitFor();
  assert.match(await page.locator("#origin").innerText(), new RegExp(venue, "i"));
}

async function orderBook(page) {
  await page.locator("#book .book-bids .book-level").first().waitFor({ timeout: 25000 });
  await page.locator("#book .book-asks .book-level").first().waitFor();
  const top = await page.locator("#book").evaluate((el) => {
    const price = (selector) => Number(el.querySelector(selector).textContent.replaceAll(",", ""));
    return [
      price(".book-bids .book-level:first-child span"),
      price(".book-asks .book-level:first-child span"),
    ];
  });
  assert(top[0] > 0 && top[1] > top[0], "Expected uncrossed bid and ask");
}

async function desktop(page) {
  await orderBook(page);
  await page.locator('[data-view="depth"]').click();
  await page.locator("#depthChart").waitFor();
  await page.locator("#depthChart").press("ArrowLeft");
  await screenshot(page, "depth");
  await page.locator('[data-view="price"]').click();
  await page.locator('[data-tool="trend"]').click();
  await page.locator("#chart").click({ position: { x: 120, y: 160 } });
  await page.locator("#chart").click({ position: { x: 300, y: 100 } });
  await page.locator('[data-tool="undo"]:enabled').waitFor();
  await page.locator('[data-tool="undo"]').click();
  assert(await page.locator('[data-tool="undo"]').isDisabled());
  await page.locator('[data-span="1"]').click();
  assert.equal(await page.locator("#intervals [aria-pressed=true]").textContent(), "1m");
  await page.locator("#expand").click();
  await page.locator("#stage.expanded").waitFor();
  await page.keyboard.press("Escape");
  await page.locator("#stage.expanded").waitFor({ state: "detached" });
  await waitForHistory(page);
  const chartImage = page.waitForEvent("download");
  await page.locator("#camera").click();
  assert.match((await chartImage).suggestedFilename(), /flux-coinbase-BTC-1m.png/);
  await page.locator("#health").click();
  await page.locator("#feedStats .feed-row[data-state]").first().waitFor();
  assert.equal(await page.locator("#feedStats .feed-row[data-state]").count(), 4);
  await screenshot(page, "feeds");
  await page.locator("#close").click();
  await selectAsset(page, "ETH");
  await selectVenue(page, "kraken");
  await orderBook(page);
  // Return to the initial active market so slow venues don't gate a tape capture.
  await selectVenue(page, "coinbase");
  await selectAsset(page, "BTC");

  await page.locator("#studies").click();
  const ema = page.locator('#studyPanel input[value="ema"]');
  const previous = await ema.isChecked();
  await ema.click();
  assert.equal(await ema.isChecked(), !previous);
  if (await page.locator("#studyPanel").isVisible()) await page.locator("#studies").click();

  const minutes = await page.locator("#chart").getAttribute("aria-label");
  const interval = minutes.startsWith("5m ") ? 15 : 5;
  await page.locator('#intervals [data-minutes="' + interval + '"]').click();
  await page.locator('#chart[aria-label^="' + interval + 'm "]').waitFor({ timeout: 30000 });
  await waitForTape(page);
  await page.locator("#pause").click();
  await page.locator('#pause[aria-pressed="true"]').waitFor();
  const before = await page.locator("#prints").innerText();
  const download = page.waitForEvent("download");
  await page.locator("#save").click();
  assert.match((await download).suggestedFilename(), /flux-btc-.*csv/);
  assert.equal(await page.locator("#prints").innerText(), before);
  await screenshot(page, "paused");
  await page.locator("#pause").click();
  await page.locator('#pause[aria-pressed="false"]').waitFor();

  const capture = page.waitForURL((url) => url.pathname === "/lab.html" && url.hash === "#capture", {
    waitUntil: "commit",
  });
  await Promise.all([capture, page.locator("#capture").click()]);
  await page.waitForFunction(() => {
    const source = document.querySelector("#source")?.textContent.trim();
    return source && !/synthetic/i.test(source) && document.querySelector("#checkDemo")?.hidden;
  });
  assert.match(await page.locator("#market option:checked").textContent(), /BTC-USD/);
  await page.locator("#tape button").first().waitFor();
  await page.locator('#tickInterval[aria-pressed="true"]').waitFor();
  await screenshot(page, "capture");
  await page.locator('#intervals [data-minutes="1"]').click();
  await page.locator('#tickInterval[aria-pressed="false"]').waitFor();
  await page.locator("#tickInterval").click();
  assert.match(await page.locator("#foot").innerText(), /arrival order/);
  await page.locator('[data-page="audit"]').click();
  await page.locator("#audit").waitFor();
  await page.locator('[data-page="audit"][aria-current="page"]').waitFor();
  await screenshot(page, "compare");
  await page
    .getByRole("link", { name: /markets/i })
    .first()
    .click();
  await page.locator("#pair").waitFor();
  assert.equal(new URL(page.url()).pathname, "/");
}

async function mobile(page) {
  const quick = page.locator("#quickCapture");
  assert(await quick.isEnabled());
  const bounds = await quick.boundingBox();
  assert(bounds.y + bounds.height <= page.viewportSize().height);
  await selectAsset(page, "ETH");
  await fits(page);
  await page.locator("#pair").click();
  await page.locator("#sheet[open] .choice").first().waitFor();
  await fits(page);
  await screenshot(page, "markets-dialog");
  await page.locator("#close").click();
  await page.locator("#sheet").waitFor({ state: "hidden" });
  await selectAsset(page, "BTC");
  await page.locator("#quickCapture").click();
  await page.locator('#tickInterval[aria-pressed="true"]').waitFor();
  await fits(page);
  await screenshot(page, "capture");
}

async function exercise(browser, url, isMobile) {
  const viewport = isMobile ? { width: 390, height: 844 } : { width: 1440, height: 960 };
  const context = await browser.newContext({ viewport, isMobile, hasTouch: isMobile });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", (error) => {
    errors.push(error.message);
    console.error(error);
  });
  try {
    const response = await page.goto(url, { waitUntil: "domcontentloaded", timeout: 30000 });
    assert(response?.ok(), "Could not load market terminal, HTTP " + response?.status());
    await Promise.all([waitForHistory(page), waitForTape(page)]);
    await fits(page);
    await page.waitForFunction(
      () => document.querySelectorAll("#prints .print").length >= 14 || performance.now() > 6000,
    );
    if (!isMobile) assert.equal(await page.locator("#chartNav").count(), 1);
    const tapeHeight = await page.locator("#prints").evaluate((el) => el.clientHeight);
    assert(
      tapeHeight >= 280 && tapeHeight <= 520,
      "Tape must scroll without growing the chart. Height " + tapeHeight,
    );
    if (isMobile) await page.locator('.mobile-views [data-panel="book"]').click();
    await orderBook(page);
    if (isMobile) {
      await screenshot(page, "order-book");
      await page.locator('.mobile-views [data-panel="tape"]').click();
      await page.locator("#prints .print").first().waitFor();
    }
    await screenshot(page, "markets");
    console.log(
      await page.locator("#connection").innerText(),
      await page.locator("#total").innerText(),
      await page.locator("#range").innerText(),
    );
    if (isMobile) await mobile(page);
    else await desktop(page);
    assert.deepEqual(errors, []);
    console.log(viewport.width + "px passed", isMobile ? "market picker" : "market controls and live replay");
  } finally {
    await context.close();
  }
}

(async () => {
  const url = new URL(process.argv[2]);
  assert(["http:", "https:"].includes(url.protocol));
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    await exercise(browser, url.href, false);
    await exercise(browser, url.href, true);
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
