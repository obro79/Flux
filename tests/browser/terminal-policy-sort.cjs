// node tests/browser/terminal-policy-sort.cjs http://127.0.0.1:PORT
"use strict";
const assert = require("node:assert/strict");
const { run, mockMarkets } = require("./terminal-router.cjs");

async function exercise(page, origin) {
  const { errors } = await mockMarkets(page, origin);
  await page.goto(origin + "/policy.html?asset=LINK&switch=3");
  const find = (q) => page.locator(q);
  const table = find("#policyRows");
  await table.waitFor();
  const current = await find("#record time").textContent();
  const rows = () => table.locator("tr").evaluateAll((nodes) => nodes.map((tr) => tr.dataset.asset));
  const original = await rows();
  const change = find('[data-sort="change"]');
  await change.click();
  const descending = await rows();
  assert.equal(descending[0], "BTC");
  assert.equal(descending.at(-1), "LINK");
  assert.equal(await find("th[aria-sort]").getAttribute("aria-sort"), "descending");
  assert.equal(new URL(page.url()).searchParams.get("sort"), "change-desc");
  await change.press("Enter");
  assert.equal((await rows())[0], "LINK");
  assert.equal(await find("#record time").textContent(), current);
  assert.equal(await table.locator("tr[aria-current=true]").getAttribute("data-asset"), "LINK");
  await page.reload();
  await find('th[aria-sort="ascending"]').waitFor();
  assert.equal(await find("#record time").textContent(), current);
  await change.click();
  assert.deepEqual(await rows(), original);
  assert.equal(await find("th[aria-sort]").count(), 0);
  await find("[data-sort=switches]").click();
  assert.equal((await rows())[0], "LINK");
  await table.locator("button").first().press("End");
  assert(
    await table
      .locator("button")
      .last()
      .evaluate((e) => e === document.activeElement),
  );
  await page.keyboard.press("Home");
  assert(
    await table
      .locator("button")
      .first()
      .evaluate((e) => e === document.activeElement),
  );

  // Force layout at every value combination, including the longest negatives
  // and sub-cent savings. Intentionally check the scroll box, not just the page.
  for (const source of ["#firstRun", "#secondRun"]) {
    if (source === "#secondRun") await find(source).click();
    await find(source + "[aria-current]").waitFor();
    await page.evaluate(() => document.fonts.ready);
    for (const width of [320, 360, 390, 500, 501, 644, 768, 929, 930, 1024, 1280, 1440]) {
      await page.setViewportSize({ width, height: 800 });
      const problems = await page.evaluate(() => {
        const table = document.getElementById("policyRows");
        const box = table.closest(".table-wrap");
        const issues = [];
        for (const profile of ["entry", "active"])
          for (const delay of [250, 1000])
            for (const usd of [10000, 50000])
              for (const side of ["sell", "buy"]) {
                for (const [key, value] of Object.entries({ profile, delay, usd, side })) {
                  document.querySelector(`[data-${key}="${value}"]`).click();
                }
                const excess = box.scrollWidth - box.clientWidth;
                const clipped = [...table.querySelectorAll("td, button")].some(
                  (el) =>
                    el.clientWidth &&
                    (el.scrollWidth > el.clientWidth + 1 || el.scrollHeight > el.clientHeight + 1),
                );
                if (table.rows.length !== 12 || excess > 0 || clipped)
                  issues.push({ width: innerWidth, profile, delay, usd, side, excess, clipped });
              }
        return issues;
      });
      assert.deepEqual(problems, [], source + " at " + width + ": " + JSON.stringify(problems));
    }
  }
  assert.deepEqual(errors, []);
  console.log("Ranking, linked decision and all 16 scenarios in both recordings at 12 widths passed");
}

run(exercise).catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
