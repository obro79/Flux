import { venues } from "./catalog.mjs";
import { icon, mark } from "./marks.mjs";
import { feeLabel } from "./router-settings.mjs";

const options = [50, 250, 1000];

function delayFields(id, fee, initial) {
  return `<label>
    <span><i class="venue">${mark(id)}</i>${venues[id]}</span>
    <small>${fee} bps</small>
    <span class="delay-entry">
      <input data-delay="${id}" type="text" aria-label="${venues[id]} delay in milliseconds"
        value="${initial ?? ""}" inputmode="numeric" autocomplete="off" maxlength="5"> ms
    </span>
  </label>`;
}

function observation(id, best) {
  const cell = (key, label) =>
    `<td role="cell"><small aria-hidden="true">${label}</small><span data-value="${key}"></span></td>`;
  return `<tr data-observation="${id}" role="row">
    <th scope="row" role="rowheader">${venues[id]}</th>
    ${cell("split", "Planned")}${cell("filled", "Filled")}
    ${cell("before", best)}${cell("after", "At arrival")}
    <td class="feed-age" role="cell" data-value="feed"></td>
  </tr>`;
}

export function latencyContent({ frame, delays, enabled, held }) {
  return `<section id="latencyPanel">
    ${latencyHeader(frame, enabled)}
    <p>Compare both routes at arrival. The best single venue is fixed at quote time. ${held ? "The frozen quote stays separate." : "No orders are sent."}</p>
    <div class="test-mode" role="group" aria-label="Latency test mode">
      <button id="venueMode" aria-pressed="true">Per venue</button>
      <button id="sweepMode" aria-pressed="false">Delay sweep</button>
    </div>
    <div id="sweepIntro" hidden>
      <p>Price one fixed order at seven delays, from 0 ms to 2 seconds. Each sample uses only updates available by its deadline.</p>
      <div class="sweep-fees">${enabled.map((id) => `<span><i class="venue">${mark(id)}</i>${venues[id]} · ${frame.fees[id]} bps</span>`).join("")}</div>
    </div>
    <fieldset id="latencyInputs">
      <legend class="sr">Assumed order delay by exchange</legend>
      <div class="delay-presets">
        <span>Order delay</span>
        ${options.map((ms) => `<button type="button" data-lag="${ms}">${ms.toLocaleString("en-US")} ms</button>`).join("")}
      </div>
      <div class="delay-fields">${enabled.map((id) => delayFields(id, frame.fees[id], delays?.[id])).join("")}</div>
    </fieldset>
    <div class="test-actions">
      <label>Trials <select class="desk-select" id="latencyCount"><option>1</option><option>10</option><option>30</option></select></label>
      <span id="latencyState"></span>
      <span id="latencyAnnouncement" class="sr" role="status" aria-atomic="true"></span>
      <button id="latencyRun">Run test</button>
    </div>
    <div id="latencyScope" hidden>
      <span><strong id="latencySource"></strong> · <span id="latencySettings"></span></span>
      <button type="button" id="reviewRun" title="Try different fees on the same books" disabled>Reprice run<i>${icon("right")}</i></button>
    </div>
    <div id="receiptFallback" role="alert" hidden>
      This run exceeds the 2 MiB replay limit. Save the quote-only books without policy history.
      <button id="quoteReceipt">Quote-only JSON</button>
    </div>
    ${latencyResults(frame, enabled)}
    <div class="test-report"><a href="/study.html#decision" target="_blank" rel="noopener">Replay a BTC split<i>${icon("trend")}</i></a><span>Recorded · 0 ms to 2 s</span></div>
    <details class="latency-about">
      <summary>How the test works</summary>
      <p>Each delay is an assumption, from 0 to 5,000 ms. Flux uses the last public update validated by that deadline in this browser. Feed lag and exchange processing times are unknown. Keep this tab visible.</p>
      <p>The zero-fee and fee-adjusted quotes optimize independently. Only the fee-adjusted plan goes forward. A positive slippage cost means a worse fill. Missing or partial fills stay out of savings averages.</p>
      <p>Retained savings divide the arrival advantage by the original advantage, only where the latter was positive. For a batch, Flux divides the two sums for those trials. Nearby observations can be correlated.</p>
      <p>CSV includes the quote-only fills. Compare CSV includes both strategies. Open the JSON in the BTC study to recalculate both decisions using the saved books and up to 25 seconds of history.</p>
      <p>Simulation assumes funded accounts and divisible quantities. It uses up to 25 levels per venue and omits order minimums, transfer costs, queue position and undisplayed liquidity.</p>
    </details>
  </section>`;
}

export function latencyHeader(frame, enabled) {
  return `<div class="test-intro">
      <strong>${frame.side === "buy" ? "Buy" : "Sell"} ${frame.quantity} ${frame.asset}</strong>
      <span>${feeLabel(frame.fees)} · ${enabled.length} venues</span>
      <button id="latencyJSON" aria-label="Download replay JSON with both strategies" disabled title="Save replay with books, history and both strategies">JSON</button>
      <button id="latencyCSV" disabled title="Download quote-only outcomes"><i>${icon("download")}</i>CSV</button>
    </div>`;
}

export function latencyResults(frame, enabled) {
  const best = frame.side === "buy" ? "Best ask" : "Best bid";
  return `<section id="sweepResults" hidden>
      <div class="trial-heading"><strong id="sweepHeading">Quote-only savings by delay</strong><span>Select a delay to inspect</span></div>
      <div id="sweepPlot" role="group" aria-label="Quote-only savings against the single venue by delay"></div>
    </section>
    <div id="latencyBatch" hidden>
      <div class="trial-heading"><strong id="batchPaired"></strong><span id="batchCounts"></span></div>
      <div class="delay-metrics">
        <div>Mean at quote<strong id="batchQuote"></strong></div>
        <div>Mean at arrival<strong id="batchMean"></strong></div>
        <div>Retained<strong id="batchRetained"></strong><small id="batchSample"></small></div>
      </div>
      <div class="batch-detail"><span>P10–P90 <b id="batchRange"></b></span></div>
      <div id="batchMissing"></div>
      <div id="trialList" role="group" aria-label="Inspect individual trials"></div>
    </div>
    <section id="policyTrial" hidden>
      <div class="trial-heading"><strong>Arrival savings vs <span id="policyBaseline"></span></strong><button id="policyCSV">Compare CSV</button></div>
      <div class="delay-metrics">
        <div>Quote only<strong id="priceArrival"></strong></div>
        <div>Latency aware<strong id="awareArrival"></strong></div>
        <div>Aware − quote only<strong id="policyDelta"></strong></div>
      </div>
      <p id="policyWhy"></p><p id="policyBatch" hidden></p>
    </section>
    <section id="latencyResult" hidden>
      <div class="trial-heading"><strong id="latencyTrial"></strong><time id="latencyDecision"></time></div>
      <div class="delay-metrics">
        <div>Zero-fee quote<strong id="latencyGross"></strong></div>
        <div>Net quote<strong id="latencyQuote"></strong></div>
        <div>At arrival<strong id="latencySavings"></strong></div>
      </div>
      <div class="test-verdict"><span id="latencyVerdict"></span><span><b id="latencyDelta"></b> <span id="retentionText">· <b id="latencyRetained"></b> retained</span></span></div>
      <table aria-label="Arrival comparison in US dollars">
        <thead><tr><th>Alternative</th><th>Fees</th><th>Slippage</th><th>Net ${frame.side === "buy" ? "cost" : "proceeds"}</th></tr></thead>
        <tbody>
          <tr><th scope="row">Quote only</th><td id="latencyRouteFee"></td><td id="latencySlip"></td><td id="latencyRouteTotal"></td></tr>
          <tr><th scope="row" id="latencySingleName"></th><td id="latencySingleFee"></td><td id="latencySingleSlip"></td><td id="latencySingleTotal"></td></tr>
        </tbody>
      </table>
      <details id="latencyEvidence">
        <summary>Quote-only fills and book updates</summary>
        <div tabindex="0" role="region" aria-label="Venue fills and book updates" class="test-scroll">
          <table role="table" aria-label="Arrival depth by exchange">
            <thead><tr><th>Exchange</th><th>Planned</th><th>Filled</th><th id="latencyBest">${best}</th><th>At arrival</th><th>Feed · age</th></tr></thead>
            <tbody role="rowgroup" id="latencyVenues">${enabled.map((id) => observation(id, best)).join("")}</tbody>
          </table>
        </div>
        <p id="latencyCoverage"></p>
      </details>
    </section>`;
}
