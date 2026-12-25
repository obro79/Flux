import { venues } from "./catalog.mjs";
import { mark } from "./marks.mjs";
import { units } from "./order-size.mjs";
import { policyLink } from "./benchmark-links.mjs";
import { usd } from "./usd.mjs";

const money = (n) => usd(n, true);

const $ = (id) => document.getElementById(id);

export function decisionSummary({
  result,
  aware,
  delays,
  decision,
  priceQuote,
  held,
  asset,
  fees,
  quantity,
  enabled,
}) {
  if (!result) {
    const choice = !fees
      ? "Check fees"
      : !enabled
        ? "Check venues"
        : !quantity
          ? "Check size"
          : held
            ? "No eligible books"
            : "No route yet";
    return { choice, reason: held ? "Resume for new prices" : "No quote available", legs: [] };
  }
  const { route, allocations } = result;
  const legs = Object.keys(allocations);
  const split = legs.length > 1;
  const choice = split ? `Split across ${legs.length} venues` : venues[legs[0]] + " only";
  const selected = (reason) => ({ choice, reason, legs });
  if (!route.complete)
    return {
      choice: "Partial fill",
      reason: `${units(route.remaining)} ${asset} unfilled`,
      legs,
    };
  if (result.baseline == null) return selected("Only a split fills this size");
  if (Object.keys(result.singles).length < 2) return selected("Only one eligible book");
  if (!split && (!aware || decision.reason !== "risk")) return selected("Best displayed price after fees");
  if (!aware) return selected("Best quoted split after fees");
  if (decision.reason === "risk" || decision.reason === "edge") {
    if (priceQuote === 0) return selected("No savings from splitting");
    const margin = priceQuote - decision.riskUsd;
    if (!margin) return selected("Quoted savings equal risk");
    const gap = money(Math.abs(margin));
    return selected(margin > 0 ? `${gap} above downside estimate` : `Risk exceeds savings by ${gap}`);
  }
  if (!delays) return selected("Set delays to estimate risk");
  if (held)
    return selected(
      decision.samples < 16 ? `Quote only · ${decision.samples}/16 at freeze` : "Quote only · Gaps at freeze",
    );
  if (decision.samples < 16) return selected(`Quote only · ${decision.samples}/16 history windows`);
  return selected("Quote only · Gaps in history");
}

export function displayDecision(frame, enabled) {
  const { aware, delays, decision } = frame;
  const state = $("policyState");
  const { choice, reason, legs } = decisionSummary(frame);
  const marks = $("routeMarks");
  const key = legs.join(",");
  if (marks.dataset.venues !== key) {
    marks.dataset.venues = key;
    marks.innerHTML = legs.map((id) => `<i class="venue">${mark(id)}</i>`).join("");
  }
  if ($("routeChoice").textContent !== choice) $("routeChoice").textContent = choice;
  if ($("routeReason").textContent !== reason) $("routeReason").textContent = reason;
  const settings = enabled?.map((id) => delays?.[id]) || [];
  const delay =
    !delays || !settings.length
      ? "Set delay"
      : new Set(settings).size === 1
        ? settings[0] + " ms"
        : "Mixed delays";
  for (const button of document.querySelectorAll("[data-policy]"))
    button.setAttribute("aria-pressed", button.dataset.policy === (aware ? "aware" : "price"));
  state.disabled = !frame.result;
  state.dataset.reason = aware ? decision.reason : "price";
  state.title = choice + ". " + reason + ". Show decision details";
  if ($("policyDelay").textContent !== delay) $("policyDelay").textContent = delay;
  $("policyDelay").disabled = $("routeLatency").disabled;
}

export function decisionText(frame) {
  const { aware, decision, result, priceQuote } = frame;
  if (result && !result.route.complete)
    return `Only ${units(result.route.filled)} ${frame.asset} can fill at displayed prices. The rest is unfilled.`;
  if (result && !result.baseline)
    return "No venue can fill this order alone. The full size requires a split.";
  if (result && Object.keys(result.singles).length === 1)
    return "Only one venue is available. Savings require a second eligible book.";
  if (!aware)
    return "Quote only ranks available prices after fees. The selected order delays do not change this allocation.";
  const name = venues[result?.baseline];
  const gap = money(Math.abs(priceQuote - decision.riskUsd));
  switch (decision.reason) {
    case "risk":
      if (priceQuote === 0) return `Use ${name} alone. Splitting offers the same price after fees.`;
      if (priceQuote === decision.riskUsd)
        return `Use ${name} alone. The quoted saving exactly matches the estimated downside of ${money(priceQuote)}.`;
      return `Use ${name} alone. The estimated downside exceeds the split’s quoted savings by ${gap}.`;
    case "edge":
      return `Keep the split. The quoted savings exceed the estimated downside by ${gap}.`;
    case "single":
      return `${name} already offers the best full quote. Splitting adds no advantage.`;
    case "capacity":
      return "No exchange can fill the entire size alone. Keep the split to reach the requested size.";
    case "partial":
      return "Displayed liquidity cannot fill the requested order. The available partial quote is shown.";
    case "cold":
      if (!frame.delays)
        return "Set a delay from 0 to 5000 ms for each venue to compare the routes. The quoted split stays in effect.";
      if (frame.held)
        return "This snapshot lacks enough recent history to estimate downside. Flux keeps the quoted split. Resume to collect new samples.";
      return "The price-based split stays in effect until enough recent books can price both alternatives at the selected delays.";
  }
}

export function inspectDecision(showSheet, frame, enabled) {
  const { decision, delays, result, priceQuote } = frame;
  const arms = (enabled ?? []).map(
    (id) =>
      `<tr><th scope="row">${venues[id]}</th><td>${frame.fees?.[id] ?? "—"} bps</td><td>${delays?.[id] ?? "—"} ms</td></tr>`,
  );
  const summary = result ? decisionText(frame) : "Choose a valid size and fees, then wait for fresh books.";
  showSheet(
    "Routing decision",
    `<section id="policyDetails">
    <div><strong>${frame.aware ? "Latency aware" : "Quote only"}</strong><time>${new Date(frame.asOf).toISOString().slice(11, 23)} UTC</time></div>
    <p>${summary}</p>
    <dl>
      <dt>Quoted advantage</dt><dd>${money(priceQuote)}</dd>
      <dt>Estimated downside</dt><dd>${money(decision.riskUsd)}</dd>
      <dt>Usable historical windows</dt><dd>${decision.attempts ? decision.samples + " / " + decision.attempts : "—"}</dd>
    </dl>
    <table><thead><tr><th>Exchange</th><th>Taker fee</th><th>Assumed delay</th></tr></thead><tbody>${arms.join("")}</tbody></table>
    <h3>How Flux chooses</h3>
    <p>Flux tests the quoted allocation and the best single venue on up to 25 seconds of recent depth. The downside estimate is the loss of advantage at the 20th percentile of historical changes, floored at zero. It is not a probability of losing. Below the 125 ms sample interval, Flux approximates shorter moves using square-root-of-time scaling.</p>
    <p>When one exchange can fill the order, a split must beat this estimate. With fewer than 16 usable windows or under 60% coverage, Flux keeps the price-based allocation. The curve always shows the original quote.</p>
    <p>In two recordings this rule did not raise average savings. It lost to the single venue less often, and it could not lose more often because it falls back to that venue.</p>
    <p>Use Test latency to change delays and compare both strategies on later books. The delays are assumptions. All fills are simulated.</p>
    <nav aria-label="Routing examples">
      <a href="${policyLink(frame, enabled).replaceAll("&", "&amp;")}">Compare all 12 assets</a>
      <a href="/study.html#decision">Replay a BTC split</a>
    </nav>
  </section>`,
  );
}
