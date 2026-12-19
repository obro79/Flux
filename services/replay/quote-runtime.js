"use strict";

// The bundled benchmark uses a fixed workload, independent of replay imports.
// All bars start at zero on the same scale. Numbers are microseconds per frame.
function renderQuoteRuntime(data) {
  const { results, runs, runtime, assets, venues, levels_per_side: levels } = data;
  const workloads = [
    ["mixed", "Mixed", "Orders, fees, price levels and venue availability change during the run."],
    [
      "receipt",
      "Same depth",
      "A new receipt has the same prices and sizes. The quote and curve can both be reused.",
    ],
    [
      "opposite",
      "Bids only",
      "Only the bids changed. These buys use the asks, so Flux checks that the book is still valid and reuses both calculations.",
    ],
    ["resize", "New size", "Changing the order size requires a new quote. The savings curve stays valid."],
    ["update", "New prices", "Changing one venue’s bids and asks requires a new quote and a new curve."],
  ];
  const maximum = Math.max(
    ...Object.values(results).flatMap((row) => Object.values(row.median_us_per_frame)),
  );
  const total = Object.values(results).reduce((n, row) => n + row.verified.checked, 0);
  $("runtimeSource").textContent =
    `Recorded local measurements · ${runtime.cpu} · Node ${runtime.node} · Synthetic depth`;
  $("timingScope").textContent =
    `Median of ${runs} run averages. Each workload covers ${assets.length} assets, ${venues.length} venues and ` +
    `${levels} levels per side, with one cold start per asset. Each path ran once to warm up before the order ` +
    `alternated. Both paths returned identical results on all ${total} test frames.`;
  $("runtimeCommand").textContent = `node scripts/benchmark_router_quotes.mjs --runs ${runs}`;

  function show(index) {
    const [key, title, explanation] = workloads[index];
    const {
      median_us_per_frame: { fresh, cached },
      verified,
    } = results[key];
    const reduction = 100 * (1 - cached / fresh);
    buttons.forEach((button, i) => button.setAttribute("aria-pressed", i === index));
    $("runtimeName").textContent = title + " · " + verified.checked + " quotes";
    $("runtimeSaving").textContent = Math.abs(reduction).toFixed(1) + "%";
    $("savingLabel").textContent = reduction < 0 ? "more time" : "less time";
    $("runtimeRange").textContent = `${fresh.toFixed(2)} → ${cached.toFixed(2)} µs per quote`;
    $("runtimeExplanation").textContent =
      explanation + ` Reused ${verified.reused_result} quotes and ${verified.reused_curve} curves.`;
  }

  const buttons = workloads.map(([key, title], i) => {
    const { fresh, cached } = results[key].median_us_per_frame;
    const button = label("button", "");
    button.dataset.workload = key;
    button.setAttribute("aria-controls", "runtimeDetail");
    button.setAttribute(
      "aria-label",
      `${title}, fresh ${fresh.toFixed(2)}, reuse ${cached.toFixed(2)} microseconds per quote`,
    );
    const bars = label("span", "", "runtime-bars");
    bars.setAttribute("aria-hidden", "true");
    for (const us of [fresh, cached]) {
      const bar = label("i", "");
      bar.style.width = (100 * us) / maximum + "%";
      bars.append(bar);
    }
    button.append(
      label("span", title),
      bars,
      label("span", fresh.toFixed(2)),
      label("span", cached.toFixed(2)),
    );
    button.onclick = () => show(i);
    button.onkeydown = (event) => {
      if (event.altKey || event.ctrlKey || event.metaKey) return;
      const last = buttons.length - 1;
      const keys = { Home: 0, End: last, ArrowUp: Math.max(0, i - 1), ArrowDown: Math.min(last, i + 1) };
      if (!Object.hasOwn(keys, event.key)) return;
      event.preventDefault();
      const next = keys[event.key];
      buttons[next].focus();
      show(next);
    };
    return button;
  });
  $("workloads").replaceChildren(...buttons);
  show(0);
}

// The public sample checks correctness and opportunity, independently of the
// synthetic CPU benchmark. A sampled tick supplies one buy and one sell.
function renderQuoteSample({ assets, cadenceMs, startedAt, seconds, usd, volumeUsd }) {
  const table = $("reuseByMarket");
  const count = (n) => n.toLocaleString("en-US");
  const rate = ({ hits, full }) => (full ? (100 * hits) / full : 0);
  const share = (row) => (row.full ? rate(row).toFixed(1) + "%" : "—");
  const total = { full: 0, hits: 0, oppositeOnlyHits: 0 };
  let skipped = 0;
  const rows = Object.entries(assets).map(([asset, { buy, sell, skips }]) => {
    const row = { asset };
    for (const key of Object.keys(total)) {
      row[key] = buy[key] + sell[key];
      total[key] += row[key];
    }
    skipped += skips;
    return row;
  });

  // A single zero-based scale for the entire table, rounded up to 5 points.
  const ceiling = Math.max(5, 5 * Math.ceil(Math.max(...rows.map(rate)) / 5));
  $("reuseCeiling").textContent = ceiling + "%";

  function makeRow(asset, row) {
    const tr = document.createElement("tr");
    const th = label("th", asset);
    th.scope = "row";
    const strip = label("span", "", "reuse-strip");
    strip.setAttribute("aria-hidden", "true");
    for (const amount of [row.hits - row.oppositeOnlyHits, row.oppositeOnlyHits]) {
      const segment = label("i", "");
      segment.style.width = (row.full ? (100 * amount) / row.full / ceiling * 100 : 0) + "%";
      strip.append(segment);
    }
    th.append(strip);
    tr.append(
      th,
      label("td", `${count(row.hits)} / ${count(row.full)}`),
      label("td", count(row.oppositeOnlyHits)),
      label("td", share(row)),
    );
    return tr;
  }
  table.tBodies[0].replaceChildren(...rows.map((row) => makeRow(row.asset, row)));
  table.tFoot.replaceChildren(makeRow("All", total));

  $("sampleShare").textContent = share(total) + " reused";
  $("sampleChecked").textContent = `${count(total.full)} quotes checked`;
  $("sampleBenefit").textContent =
    `All ${count(total.hits)} reused quotes and curves matched a fresh calculation. ` +
    `Checking only the side needed for the order saved ${count(total.oppositeOnlyHits)} recalculations.`;
  $("sampleScope").textContent =
    `Recorded ${startedAt.slice(0, 10)} at ${startedAt.slice(11, 16)} UTC. Both directions were priced every ` +
    `${cadenceMs} ms for ${seconds} s per market. Size was fixed near $${count(usd)} at the first full snapshot, ` +
    `with the $${count(volumeUsd)} fee tier at each venue.`;
  $("sampleSkips").textContent =
    `${count(skipped)} samples lacked four valid books. Each gap reset the cache. ` +
    "These counts measure reuse opportunities. No trades were placed or timed.";
}
