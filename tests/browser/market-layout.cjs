// Run against the local site preview. Quotes, candles, trades and depth stay offline.
const assert = require("node:assert/strict");
const { crc32 } = require("node:zlib");
const { chromium } = require("playwright-core");
const widths = [320, 390, 560, 768, 860, 1024, 1100, 1280, 1440];
const prices = {
  BTC: 101234.56,
  ETH: 3456.78,
  SOL: 130.567,
  XRP: 0.76466,
  DOGE: 0.045918,
  ADA: 0.12621,
  LINK: 7.5561,
  AVAX: 9.7654,
  LTC: 67.567,
  SUI: 1.23456,
  XLM: 0.123456,
  DOT: 2.34567,
};
const assets = Object.keys(prices);
const asOf = Date.UTC(2026, 4, 20, 12, 1);
const finePrices = {
  kraken: { DOGE: 0.0459178, ADA: 0.126211, LINK: 7.55604 },
  bitfinex: { DOGE: 0.00045917 }, // Five significant digits at the eight-decimal boundary.
};
const digits = (value) => String(value).split(".")[1]?.length ?? 0;
const round = (value, precision) => Number(value.toFixed(precision));
const quotes = ["coinbase", "kraken", "bitstamp", "bitfinex"].flatMap((venue, i) =>
  assets.map((asset) => {
    // Use decimal prices for high and low, avoiding synthetic multiplication tails.
    const price =
      finePrices[venue]?.[asset] ?? round(prices[asset] * (1 + 0.0001 * i), digits(prices[asset]));
    const precision = Math.max(digits(prices[asset]), digits(price));
    const step = 10 ** -precision;
    return {
      venue,
      asset,
      price,
      bid: round(price - step, precision),
      ask: round(price + step, precision),
      open: venue === "kraken" ? null : round(price * 0.89, precision),
      low: round(price * 0.87, precision),
      high: round(price * 1.03, precision),
      volume: round(280000000 / price, 4),
    };
  }),
);

const quoteFor = (venue, asset) => quotes.find((q) => q.asset === asset && q.venue === venue);

function krakenBook(symbol) {
  const { price } = quoteFor("kraken", symbol.split("/")[0]);
  const precision = digits(price);
  // Sparse levels can be spaced ten ticks apart and still need the final digit.
  const step = symbol === "DOGE/USD" ? 0.000001 : 10 ** -precision;
  const side = (sign) =>
    Array.from({ length: 25 }, (_, i) => ({
      price: round(price + sign * (i + 1) * step, precision),
      qty: 12345.678,
    }));
  const bids = side(-1),
    asks = side(1);
  // Kraken checks the decimal digits in wire order, best asks before best bids.
  const digest = [...asks.slice(0, 10), ...bids.slice(0, 10)]
    .flatMap((level) => [level.price, level.qty])
    .map((value) => String(value).replace(".", "").replace(/^0+/, ""))
    .join("");
  return { channel: "book", type: "snapshot", data: [{ symbol, bids, asks, checksum: crc32(digest) }] };
}

async function fixtures(page, origin) {
  await page.clock.setFixedTime(asOf);
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (url.pathname === "/api/quotes") return route.fulfill({ json: { quotes, asOf } });
    if (url.pathname === "/api/history") {
      const { asset, venue, minutes: period } = Object.fromEntries(url.searchParams);
      const minutes = Number(period),
        step = minutes * 60000;
      const { price } = quoteFor(venue, asset);
      const precision = Math.max(digits(prices[asset]), digits(price));
      const bars = Array.from({ length: 96 }, (_, i) => {
        const close = round(price * (1 - 0.0001 * (95 - i)), precision);
        return {
          time: asOf - (asOf % step) - (95 - i) * step,
          open: close,
          high: close,
          low: close,
          close,
          volume: 10,
        };
      });
      return route.fulfill({ json: { asset, venue, minutes, asOf, bars } });
    }
    if (url.pathname.startsWith("/api/")) return route.abort();
    return route.continue();
  });
  await page.routeWebSocket(/.*/, (socket) =>
    socket.onMessage((data) => {
      const { channel, product_ids, params, symbol } = JSON.parse(data);
      if (params?.channel === "ticker") {
        const rows = Object.entries(finePrices.kraken).map(([asset, last]) => ({
          symbol: asset + "/USD",
          last,
          change: round(last * 0.11, digits(last)),
          timestamp: new Date(asOf).toISOString(),
        }));
        socket.send(JSON.stringify({ channel: "ticker", type: "snapshot", data: rows }));
      } else if (params?.channel === "book") {
        socket.send(JSON.stringify(krakenBook(params.symbol[0])));
      } else if (channel === "book" && symbol === "tDOGE:USD") {
        const price = finePrices.bitfinex.DOGE;
        socket.send(JSON.stringify({ event: "subscribed", channel, symbol, chanId: 1 }));
        socket.send(
          JSON.stringify([
            1,
            [
              [round(price - 1e-8, 8), 1, 12345],
              [round(price + 1e-8, 8), 1, -9876],
            ],
            1,
          ]),
        );
      } else if (channel === "market_trades") {
        const trades = product_ids.map((product_id, i) => ({
          product_id,
          trade_id: String(i + 1),
          side: "BUY",
          time: new Date(asOf).toISOString(),
          price: String(prices[product_id.split("-")[0]]),
          size: "0.000001",
        }));
        socket.send(JSON.stringify({ channel, events: [{ type: "update", trades }] }));
      } else if (channel === "level2") {
        const [product_id] = product_ids;
        const price = prices[product_id.split("-")[0]];
        const precision = digits(price);
        const updates = ["bid", "offer"].flatMap((side) =>
          Array.from({ length: 25 }, (_, i) => ({
            side,
            price_level: (price + (side === "bid" ? -1 : 1) * (i + 1) * 10 ** -precision).toFixed(precision),
            new_quantity: price < 1 ? "123456.789" : "0.000001",
          })),
        );
        socket.send(
          JSON.stringify({
            channel: "l2_data",
            sequence_num: 0,
            events: [{ type: "snapshot", product_id, updates }],
          }),
        );
      }
    }),
  );
}

async function inspect() {
  await new Promise(requestAnimationFrame);
  await new Promise(requestAnimationFrame);
  const issues = new Set();
  if (document.documentElement.scrollWidth > innerWidth) issues.add("page overflows horizontally");
  const visible = (el) => el.getClientRects().length && getComputedStyle(el).visibility !== "hidden";
  const overlaps = (a, b) =>
    Math.min(a.right, b.right) - Math.max(a.left, b.left) > 1 &&
    Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top) > 1;
  const groups = [
    ".toolbar",
    ".chart-tabs",
    ".mobile-views",
    ".chart-foot",
    ".overview",
    ".section-head",
    ".watch-button",
    ".tape-cols",
    ".book-head",
    ".book-columns",
    ".book-level",
    ".book-spread",
    "#venues tr",
    "#readout",
  ];
  for (const selector of groups) {
    for (const group of document.querySelectorAll(selector)) {
      if (!visible(group)) continue;
      const bounds = group.getBoundingClientRect();
      if (selector === ".book-head" && group.scrollWidth > group.clientWidth + 1)
        issues.add("Order book display controls overflow");
      const panel = group.closest("section");
      const frame = panel?.getBoundingClientRect();
      const boxes = [...group.querySelectorAll("svg.mini, button svg")]
        .filter(visible)
        .map((icon) => [icon.getBoundingClientRect(), "graphic"]);
      const nodes = document.createTreeWalker(group, NodeFilter.SHOW_TEXT);
      while (nodes.nextNode()) {
        const node = nodes.currentNode;
        const el = node.parentElement;
        if (!node.textContent.trim() || !visible(el) || el.closest("select,svg")) continue;
        const range = document.createRange();
        range.selectNodeContents(node);
        const box = range.getBoundingClientRect();
        const text = node.textContent.trim();
        for (let p = el; p !== group; p = p.parentElement) {
          if (getComputedStyle(p).overflowX === "visible") continue;
          const clip = p.getBoundingClientRect();
          if (box.left < clip.left - 1 || box.right > clip.right + 1) issues.add(selector + " clips " + text);
        }
        if (box.left < bounds.left - 1 || box.right > bounds.right + 1)
          issues.add(selector + " spills " + text);
        if (
          frame &&
          (box.left < frame.left - 1 ||
            box.right > frame.right + 1 ||
            box.top < frame.top - 1 ||
            box.bottom > frame.bottom + 1)
        )
          issues.add(selector + " outside " + panel.id + ": " + text);
        for (const [other, name] of boxes) {
          if (overlaps(box, other)) issues.add(selector + " overlaps " + text + " / " + name);
        }
        boxes.push([box, text]);
      }
      const buttons = [...group.querySelectorAll("button")].filter(visible);
      for (const [i, button] of buttons.entries()) {
        const box = button.getBoundingClientRect();
        const name = button.id || button.innerText;
        if (box.left < bounds.left - 1 || box.right > bounds.right + 1)
          issues.add(selector + " spills button " + name);
        if (buttons.slice(0, i).some((other) => overlaps(box, other.getBoundingClientRect())))
          issues.add(selector + " overlaps button " + name);
      }
    }
  }
  return [...issues];
}

async function checkBookControls(page) {
  const spread = page.locator(".book-spread");
  const original = await spread.innerText();
  const balance = page.locator(".book-balance");
  const asks = page.locator(".book-asks");
  const bids = page.locator(".book-bids");
  const bothHeight = (await bids.boundingBox()).height;
  await page.getByRole("radio", { name: "Bids and asks" }).focus();
  for (const name of ["Bids only", "Asks only", "Bids and asks"]) {
    await page.keyboard.press("ArrowRight");
    assert(await page.getByRole("radio", { name }).isChecked());
    assert.equal(await asks.isVisible(), name !== "Bids only");
    assert.equal(await bids.isVisible(), name !== "Asks only");
    assert.equal(await balance.isVisible(), name === "Bids and asks");
    assert.equal(await spread.innerText(), original);
    if (name === "Bids only") assert((await bids.boundingBox()).height >= 2 * bothHeight);
  }
}

async function exercise(page, origin) {
  const failures = new Set();
  page.setDefaultTimeout(4000);
  page.on("pageerror", (error) => failures.add(error.message));
  await fixtures(page, origin);
  await page.goto(origin);
  await page.evaluate(() => document.fonts.ready);
  await page.locator("#readout b").first().waitFor();
  await page.locator(".print").first().waitFor();
  await page.locator("#studies").press("Enter");
  await page.locator('#studyPanel input[value="ema"]:focus').waitFor();
  await page.keyboard.press("Space");
  await page.keyboard.press("Escape");
  await page.locator("#studies:focus").waitFor();
  await page.locator('#chart[aria-label*="EMA 12"]').waitFor();
  await page.locator("#expand").click();
  assert.equal(await page.locator("#expandedSymbol").innerText(), "BTC/USD");
  assert.equal(await page.locator("#expandedVenue").innerText(), "Coinbase");
  assert.equal(await page.locator("#expandedPrice").innerText(), await page.locator("#price").textContent());
  await page.keyboard.press("Escape");
  await page.locator("#studies").press("Enter");
  await page.keyboard.press("Space");
  await page.keyboard.press("Escape");
  for (const width of widths) {
    await page.setViewportSize({ width, height: 900 });
    const check = async () => {
      for (const issue of await page.evaluate(inspect)) failures.add(width + "px " + issue);
    };
    const panel = async (name) => {
      if (width <= 555) await page.locator(`.mobile-views [data-panel="${name}"]`).click();
      await page.locator("#" + name).waitFor();
    };
    if (width === 320 || width === 390) {
      const tools = page.locator("#drawingTools");
      assert(await tools.isHidden());
      const chart = page.locator("#chart");
      assert.equal((await chart.boundingBox()).width, width);
      await page.locator("#drawToggle").click();
      assert(await tools.isVisible());
      await check();
      await page.keyboard.press("Escape");
      assert(await tools.isHidden());
      assert(await page.locator("#drawToggle:focus").count());
    }
    if (width === 390 || width === 1100) {
      await panel("book");
      await page.locator(".book-bids .book-level").first().waitFor();
      await checkBookControls(page);
    }
    await panel("watch");
    const seen = [];
    for (let i = 0; i < 3; i++) {
      await check();
      seen.push(
        ...(await page
          .locator(".watch-button:visible")
          .evaluateAll((rows) =>
            rows.map((row) => row.querySelector(".quote b").innerText.startsWith("$") && row.dataset.asset),
          )),
      );
      for (const ticker of seen.slice(-4)) {
        await page.locator(`.watch-button[data-asset="${ticker}"]`).click();
        assert.equal(await page.locator("#symbol").innerText(), ticker + "/USD");
        if (width > 555) await page.locator(".book-level").first().waitFor();
        await check();
        for (const [venue, samples] of Object.entries(finePrices)) {
          if (!samples[ticker]) continue;
          await panel("venues");
          await page.locator(`#venueRows [data-venue="${venue}"] button`).click();
          assert.equal(await page.locator("#price").innerText(), "$" + samples[ticker]);
          await check();
          await panel("book");
          await page.locator(".book-level").first().waitFor();
          await check();
          if (venue === "kraken" && ticker === "DOGE") {
            const bid = page.locator(".book-bids .book-level:first-child span").first();
            assert.equal(await bid.innerText(), "0.0459168");
            await page.locator('[data-view="depth"]').click();
            await page.locator("#depthChart").press("ArrowLeft");
            await page.locator('#depthChart[aria-label*="Bid $0.0459168"]').waitFor({ timeout: 3000 });
            await page.locator('[data-view="price"]').click();
          }
          await panel("venues");
          await page.locator('#venueRows [data-venue="coinbase"] button').click();
          await panel("watch");
        }
      }
      await page.locator("#nextPage").click();
    }
    assert.deepEqual(seen.sort(), [...assets].sort());
    await page.locator("#nextPage").click();
    await page.locator('.watch-button[data-asset="DOGE"]').click();
    await page.locator("#prevPage").click();
    for (const asset of ["DOGE", "BTC"]) {
      if (asset === "BTC") {
        await panel("watch");
        await page.locator('.watch-button[data-asset="BTC"]').click();
      }
      await panel("book");
      await page.locator(".book-level").first().waitFor();
      await check();
      if (width <= 555) {
        for (const name of ["venues", "tape"]) {
          await panel(name);
          await check();
        }
      }
    }
  }
  assert.equal(failures.size, 0, [...failures].join("\n"));
}

(async () => {
  const url = new URL(process.argv[2] || "http://127.0.0.1:4481/");
  assert(url.protocol === "http:" && ["127.0.0.1", "localhost"].includes(url.hostname));
  const browser = await chromium.launch({ channel: "chrome", headless: true });
  try {
    const page = await browser.newPage({ serviceWorkers: "block" });
    await exercise(page, url.origin);
    console.log("Markets layout passed at", widths.join(", "));
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
