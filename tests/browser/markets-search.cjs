// Run against the local static preview. All quotes are fixtures and all sockets stay offline.
const assert = require("node:assert/strict");
const { chromium } = require("playwright-core");

async function exercise(page, origin) {
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.setDefaultTimeout(5000);
  await page.routeWebSocket(/.*/, (socket) => {
    socket.onMessage((message) => {
      const { event, data } = JSON.parse(message);
      if (event !== "bts:subscribe") return;
      const channel = data.channel;
      if (channel === "live_trades_adausd") socket.send(JSON.stringify({ event: "bts:error", channel }));
      if (channel === "live_trades_solusd") {
        const trade = {
          id: 42,
          price: 79.123,
          amount: 1,
          type: 0,
          microtimestamp: String(Date.now() * 1000),
        };
        socket.send(JSON.stringify({ event: "trade", channel, data: trade }));
      }
    });
  });
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (url.pathname === "/api/quotes") {
      const quotes = [
        { asset: "BTC", venue: "coinbase", price: 92000, open: 90000 },
        { asset: "XLM", venue: "coinbase", price: 0.112345, open: 0.1 },
        { asset: "XLM", venue: "kraken", price: 0.123456, open: 0.1 },
      ];
      return route.fulfill({ json: { quotes, asOf: Date.now() } });
    }
    if (url.pathname.startsWith("/api/")) return route.fulfill({ json: { bars: [] } });
    return route.continue();
  });
  await page.goto(origin);
  const find = (selector) => page.locator(selector);
  await find("#price").filter({ hasText: "$92,000.00" }).waitFor();
  await find("#pair").click();
  const search = page.getByRole("searchbox");
  const results = find("#market-results .choice:visible");
  assert.equal(await results.count(), 12);
  assert.equal(await search.evaluate((el) => el === document.activeElement), false);
  await search.fill("no-match");
  assert.equal(await results.count(), 0);
  assert(await page.getByText("No matching markets").isVisible());
  await page.getByRole("button", { name: "Clear search" }).click();
  assert.equal(await results.count(), 12);
  await search.fill("stellar");
  assert.equal(await results.getAttribute("data-asset"), "XLM");
  assert.equal(await results.locator("strong").innerText(), "$0.112345");
  await find('.market-venues [data-venue="kraken"]').click();
  await search.fill("xlm");
  assert.equal(await results.locator("strong").innerText(), "$0.123456");
  await search.press("ArrowDown");
  assert.equal(await find(".choice:focus").getAttribute("data-asset"), "XLM");
  await page.keyboard.press("Enter");
  await find("#sheet").waitFor({ state: "hidden" });
  assert.equal(await find("#price").innerText(), "$0.123456");
  assert.equal(await find("#origin").innerText(), "Kraken");

  await page.keyboard.press("/");
  await search.fill("btc");
  await search.press("Escape");
  assert.equal(await search.inputValue(), "");
  assert.equal(await results.count(), 12);
  await search.press("ArrowUp");
  assert.equal(await find(".choice:focus").getAttribute("data-asset"), "DOT");
  await page.keyboard.press("Home");
  assert.equal(await find(".choice:focus").getAttribute("data-asset"), "BTC");
  await page.keyboard.press("Escape");
  await find("#sheet").waitFor({ state: "hidden" });

  const panels = ["book", "venues", "tape", "watch"];
  for (const panel of panels) {
    const tab = find(`.mobile-views [data-panel="${panel}"]`);
    await tab.click();
    assert.equal(await tab.getAttribute("aria-pressed"), "true");
    for (const id of panels) assert.equal(await find("#" + id).isVisible(), id === panel);
  }
  assert.equal(await find("#pageLabel").innerText(), "3 / 3");
  assert.equal(await find('#assets [aria-pressed="true"] .quote b').innerText(), "$0.123456");
  await find("#prevPage").click();
  assert.equal(await find("#pageLabel").innerText(), "2 / 3");
  await find('#assets [data-asset="DOGE"]').click();
  assert.equal(new URL(page.url()).searchParams.get("asset"), "DOGE");
  await find("#nextPage").click();
  assert(await find('#assets [data-asset="XLM"]').isVisible());

  // A rejected product must not hide sibling activity or mark quiet markets unavailable.
  await find('.mobile-views [data-panel="venues"]').click();
  await find("#venueStats").click();
  const cells = find("#activity button[data-market]");
  const bitstamp = (symbol) => find(`#activity [data-market="bitstamp"][data-symbol="${symbol}"]`);
  await bitstamp("ADA").filter({ hasText: "N/A" }).waitFor();
  assert.equal(await cells.count(), 48);
  assert.match(await find("#rejected").innerText(), /unavailable.*Bitstamp ADA/i);
  assert.match(await bitstamp("ADA").getAttribute("aria-label"), /rejected/i);
  assert.equal(await bitstamp("XRP").innerText(), "—");
  assert.equal(await bitstamp("SOL").innerText(), "1");
  assert.equal(await find("#observed").innerText(), "1 / 48 with trades");
  await page.evaluate(() => document.fonts.ready.then(() => true));
  for (const width of [390, 320]) {
    await page.setViewportSize({ width, height: 700 });
    assert(
      await find("#sheet").evaluate((el) => el.scrollWidth <= el.clientWidth && el.offsetWidth <= innerWidth),
      "Feed health dialog overflow at " + width + "px",
    );
  }
  await bitstamp("SOL").click();
  await find("#sheet").waitFor({ state: "hidden" });
  assert.equal(await find("#origin").innerText(), "Bitstamp");
  assert.equal(await find("#symbol").innerText(), "SOL/USD");
  assert.deepEqual(errors, []);
}

(async () => {
  const url = new URL(process.argv[2] || "http://127.0.0.1:4481/");
  assert(url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname));
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({
      serviceWorkers: "block",
      viewport: { width: 390, height: 844 },
    });
    await exercise(page, url.origin);
    console.log("Offline mobile market search, navigation and feed health passed");
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
