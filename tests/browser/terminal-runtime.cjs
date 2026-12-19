// node tests/browser/terminal-runtime.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { readFile } = require("node:fs/promises");
const { join } = require("node:path");
const { run } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const readResult = async (name) =>
    JSON.parse(await readFile(join(__dirname, "../../docs/results", name), "utf8"));
  const [evidence, study] = await Promise.all([
    readResult("router-quote-cache.json"),
    readResult("router-quote-live.json"),
  ]);
  const order = ["mixed", "receipt", "opposite", "resize", "update"];
  const buttons = page.locator("button[data-workload]");
  const button = (key) => page.locator(`button[data-workload="${key}"]`);
  const detail = page.locator("#runtimeDetail");
  const saving = page.locator("#runtimeSaving");
  const errors = [];
  page.setDefaultTimeout(7000);
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/*", (route) =>
    new URL(route.request().url()).origin === origin ? route.continue() : route.abort(),
  );
  async function checkLanding() {
    await page.waitForFunction(() => {
      const summary = document.querySelector("#quoteSample[open] > summary");
      if (!summary) return false;
      const { left, top, width, height } = summary.getBoundingClientRect();
      return (
        top >= 0 &&
        top < 100 &&
        summary.contains(document.elementFromPoint(left + width / 2, top + height / 2))
      );
    });
    await page.locator("#reuseByMarket").waitFor();
  }

  await page.goto(origin + "/lab.html#reuse");
  await checkLanding();
  await page.context().setOffline(true);
  await page.locator('[data-page="replay"]').click();
  await page.locator("#replay").waitFor();
  await page.goto(origin + "/lab.html#reuse");
  await checkLanding();
  await page.goBack();
  await page.locator("#replay").waitFor();
  await page.goForward();
  await checkLanding();
  await page.goto(origin + "/lab.html#results");
  await detail.waitFor();
  assert.deepEqual(await buttons.evaluateAll((nodes) => nodes.map((node) => node.dataset.workload)), order);

  const sample = page.locator("details#quoteSample");
  const summary = sample.locator("summary").first();
  const table = sample.locator("#reuseByMarket");
  const markets = Object.entries(study.assets);
  assert.equal(markets.length, 12);
  function counts(observations) {
    const sum = (key) => observations.reduce((n, row) => n + row.buy[key] + row.sell[key], 0);
    return { hits: sum("hits"), full: sum("full"), opposite: sum("oppositeOnlyHits") };
  }
  function reuseRow(name, observations) {
    const count = (n) => n.toLocaleString("en-US");
    const { hits, full, opposite } = counts(observations);
    return [name, count(hits) + " / " + count(full), count(opposite), ((100 * hits) / full).toFixed(1) + "%"];
  }
  const expected = markets.map(([name, observations]) => reuseRow(name, [observations]));
  const total = reuseRow("All", Object.values(study.assets));

  async function checkStrips() {
    const scale = table.locator(".reuse-scale");
    assert.equal(await scale.locator("span").first().innerText(), "0%");
    const ceiling = parseFloat(await table.locator("#reuseCeiling").innerText());
    const axis = await scale.boundingBox();
    const strips = await table.locator(".reuse-strip:visible").evaluateAll((nodes) =>
      nodes.map((node) =>
        Array.from(node.children, (segment) => {
          const { left, right } = segment.getBoundingClientRect();
          return { left, right };
        }),
      ),
    );
    const groups = [...markets.map(([name, row]) => [name, [row]]), ["All", Object.values(study.assets)]];
    assert.equal(strips.length, groups.length);
    groups.forEach(([name, rows], i) => {
      const { hits, full, opposite } = counts(rows);
      const x = (n) => axis.x + (axis.width * 100 * n) / (full * ceiling);
      const [same, oneSide] = strips[i];
      assert(Math.abs(same.left - axis.x) < 1, name + " baseline");
      assert(Math.abs(same.right - x(hits - opposite)) < 1, name + " same depth");
      assert(Math.abs(oneSide.left - same.right) < 1, name + " segment boundary");
      assert(Math.abs(oneSide.right - x(hits)) < 1, name + " total reuse");
    });
  }

  async function checkSample(width) {
    await summary.waitFor();
    assert((await summary.innerText()).trim(), "Missing quote sample summary");
    if (!(await table.isVisible())) await summary.click();
    await table.waitFor();
    const cells = (selector) =>
      table
        .locator(selector)
        .evaluateAll((rows) =>
          rows.map((row) => Array.from(row.cells, (cell) => cell.innerText.trim().replace(/\s+/g, " "))),
        );
    assert.deepEqual(await cells("tbody tr"), expected);
    assert.deepEqual(await cells("tfoot tr"), [total]);
    if (width >= 380) await checkStrips();
    else assert(await table.locator(".reuse-scale").isHidden());
    if (width <= 840) {
      const [summary, data, method] = await Promise.all(
        ["#sampleBenefit", "#reuseByMarket", "#sampleScope"].map((key) => page.locator(key).boundingBox()),
      );
      assert(summary.y + summary.height <= data.y && data.y + data.height <= method.y);
    }
    const fits = await sample.evaluate((el) =>
      [el, ...el.querySelectorAll("summary, #reuseByMarket, td, th")].every((node) => {
        const rect = node.getBoundingClientRect();
        return (
          rect.width > 0 &&
          rect.left >= -1 &&
          rect.right <= innerWidth + 1 &&
          node.scrollWidth <= node.clientWidth + 1
        );
      }),
    );
    assert(fits, "Quote sample overflow at " + width);
    await summary.click();
    await table.waitFor({ state: "hidden" });
  }

  function checkTimes(text, key) {
    const { fresh, cached } = evidence.results[key].median_us_per_frame;
    for (const value of [fresh, cached])
      assert(text.includes(value.toFixed(2)), key + " missing " + value.toFixed(2) + " in " + text);
  }

  async function selected(key, width) {
    const states = await buttons.evaluateAll((nodes) =>
      nodes.map((node) => node.getAttribute("aria-pressed")),
    );
    assert.deepEqual(
      states,
      order.map((name) => String(name === key)),
      key + " selection at " + width,
    );
    const text = await detail.innerText();
    checkTimes(text, key);
    // The detail must identify this row even when the displayed name differs
    // from its internal workload key. Ignore units and shared column labels.
    const words = (s) => s.toLowerCase().match(/[a-z]+/g) || [];
    const labels = (await buttons.allInnerTexts()).map(words);
    const names = labels[order.indexOf(key)].filter((word) =>
      labels.every((row, i) => order[i] === key || !row.includes(word)),
    );
    assert(
      [key, ...names].some((name) => words(text).includes(name)),
      key + " missing from " + text,
    );
    const { fresh, cached } = evidence.results[key].median_us_per_frame;
    const percent = Math.abs(100 * (1 - cached / fresh)).toFixed(1) + "%";
    assert.equal(await page.locator("#savingLabel").innerText(), cached > fresh ? "more time" : "less time");
    const displayed = (await saving.innerText()).replace(/\s/g, "").match(/\d+(?:\.\d+)?%/);
    assert.equal(displayed?.[0], percent, key + " expected " + percent);
    const overflow = await page.evaluate(() => {
      const cells = document.querySelectorAll("button[data-workload], #runtimeDetail, #runtimeSaving");
      return [...cells]
        .filter((el) => {
          const rect = el.getBoundingClientRect();
          return rect.left < -1 || rect.right > innerWidth + 1 || el.scrollWidth > el.clientWidth + 1;
        })
        .map((el) => el.id || el.dataset.workload);
    });
    assert.deepEqual(overflow, [], "Runtime comparison overflow at " + width);
  }

  for (const width of [320, 390, 1024, 1440]) {
    await page.setViewportSize({ width, height: 820 });
    await selected("mixed", width);
    for (const key of order) checkTimes(await button(key).innerText(), key);
    await button("mixed").focus();
    for (const [action, key] of [
      ["ArrowDown", "receipt"],
      ["ArrowDown", "opposite"],
      ["ArrowDown", "resize"],
      ["End", "update"],
      ["Home", "mixed"],
    ]) {
      await page.keyboard.press(action);
      await selected(key, width);
    }
    await button("update").click();
    await selected("update", width);
    await button("mixed").click();
    await checkSample(width);
  }

  const [file] = await Promise.all([page.waitForEvent("download"), page.locator("#saveResults").click()]);
  const results = JSON.parse(await readFile(await file.path(), "utf8"));
  assert.deepEqual(results.quoteCache, evidence);
  assert.deepEqual(results.quoteStudy, study);
  assert(results.native, "The system tests download must retain the native benchmark");
  assert.deepEqual(errors, []);
  console.log(
    "Five runtime workloads and 12 markets matched the recorded results and offline JSON at four widths",
  );
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
