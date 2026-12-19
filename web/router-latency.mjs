import { venues } from "./catalog.mjs";
import { policyCSV } from "./router-policy-trials.mjs";
import { showPolicy } from "./router-comparison.mjs";
import { latencyContent } from "./router-latency-content.mjs";
import { downloadCSV, downloadJSON } from "./capture.mjs";
import { horizons, measureHorizons, measureTrial } from "./router-experiment.mjs";
import { plotSweep } from "./router-sweep.mjs";
import { executionReceipt } from "./router-receipt.mjs";
import { reviewRun } from "./router-replay-view.mjs";
import { showTrial, showBatch } from "./router-results.mjs";
import { defaultDelays, ids, parseDelay, perVenue } from "./router-settings.mjs";
import { trialCSV } from "./router-trials.mjs";

const $ = (id) => document.getElementById(id);
export function openLatency(config) {
  const { showSheet, frame, enabled, pool, onDelays } = config;
  const lifecycle = new AbortController();
  let active = null;
  let trials = [];
  let sweepMode = false;
  // The visible evidence belongs to its own run, independent of the draft controls.
  let selectBar;
  let pinned = null;
  let selected = 0;
  let current = config.delays;
  const initial = config.delays ?? defaultDelays;
  const settings = {
    history: config.history,
    asset: frame.asset,
    quantity: frame.quantity,
    side: frame.side,
    fees: frame.fees,
    enabled,
  };
  showSheet("Latency test", latencyContent(config));
  const run = $("latencyRun");
  const status = $("latencyState");
  const count = $("latencyCount");
  const download = $("latencyCSV");
  const json = $("latencyJSON");
  const inputs = Array.from(document.querySelectorAll("#latencyInputs [data-delay]"));
  const presets = document.querySelectorAll("#latencyInputs [data-lag]");

  function beginResults(samples) {
    trials = samples;
    $("receiptFallback").hidden = true;
    pinned = null;
    $("policyTrial").hidden = true;
    $("trialList").replaceChildren();
    selectBar = null;
    $("sweepPlot").replaceChildren();
    $("sweepResults").hidden = $("latencyBatch").hidden = $("latencyResult").hidden = true;
  }
  function describeResults(limit) {
    const delays = trials[0].delays;
    const detail =
      new Set(enabled.map((id) => delays[id])).size === 1
        ? delays[enabled[0]] + " ms per venue"
        : enabled.map((id) => venues[id] + " " + delays[id] + " ms").join(" · ");
    $("latencyScope").hidden = false;
    $("latencySource").textContent = "Results";
    $("latencySettings").textContent = selectBar
      ? "Delay sweep · One quote · 7 delays from 0 ms to 2 s"
      : `${trials.length} of ${limit} observed · ${detail}`;
  }
  function markPrevious() {
    if (trials.length) $("latencySource").textContent = "Previous run";
  }
  function report(message, outcome = "") {
    status.textContent = message;
    $("latencyAnnouncement").textContent = [message, outcome].filter(Boolean).join(". ");
  }
  function validate(changed) {
    const next = { ...initial };
    for (const input of inputs) {
      const ms = parseDelay(input.value);
      input.setAttribute("aria-invalid", ms == null);
      next[input.dataset.delay] = ms;
    }
    current = ids.every((id) => next[id] != null) ? next : null;
    run.disabled = !current;
    for (const button of presets)
      button.setAttribute(
        "aria-pressed",
        !!current && enabled.every((id) => current[id] === Number(button.dataset.lag)),
      );
    markPrevious();
    const hint = current ? "Simulated delay" : "Enter 0–5,000 ms";
    status.textContent = trials.length ? "Next run · " + hint : hint;
    if (changed && current) onDelays(current);
  }
  for (const input of inputs) input.oninput = () => validate(true);
  for (const button of presets)
    button.onclick = () => {
      for (const input of inputs) input.value = button.dataset.lag;
      validate(true);
    };
  count.onchange = () => validate(false);
  validate(false);

  function mode(sweep) {
    if (sweep === sweepMode || active) return;
    markPrevious();
    sweepMode = sweep;
    $("venueMode").setAttribute("aria-pressed", !sweep);
    $("sweepMode").setAttribute("aria-pressed", sweep);
    $("sweepIntro").hidden = !sweep;
    $("latencyInputs").hidden = count.closest("label").hidden = sweep;
    run.textContent = sweep ? "Run sweep" : "Run test";
    if (!sweep) return validate(false);
    run.disabled = false;
    status.textContent = trials.length ? "Next run · Seven delays" : "One quote · Seven delays";
  }
  $("venueMode").onclick = () => mode(false);
  $("sweepMode").onclick = () => mode(true);

  function inspect(index) {
    selected = index;
    const trial = trials[index];
    showTrial(trial);
    showPolicy(trials, trial, Boolean(selectBar));
    if (selectBar) {
      selectBar(index);
      $("latencyTrial").textContent = "Quote only · " + horizons[index].toLocaleString("en-US") + " ms";
      return;
    }
    $("latencyTrial").textContent = trials.length > 1 ? "Quote only · Trial " + (index + 1) : "Quote only";
    showBatch(trials, index, (selected) => {
      pinned = selected;
      inspect(selected);
    });
  }
  function stop() {
    active?.abort();
  }
  function close() {
    lifecycle.abort();
    stop();
  }
  window.addEventListener("pagehide", close, { signal: lifecycle.signal });
  $("sheet").addEventListener("close", close, { once: true, signal: lifecycle.signal });
  const isOpen = () => !lifecycle.signal.aborted && $("sheet").open && run.isConnected;
  download.onclick = () => {
    try {
      downloadCSV(trialCSV(trials), `flux-latency-${frame.asset}-${frame.side}-${trials[0].frame.asOf}.csv`);
    } catch {
      report("Could not export these trials.");
    }
  };

  $("policyCSV").onclick = () => {
    try {
      downloadCSV(policyCSV(trials), "flux-compare-" + frame.asset + "-" + trials[0].frame.asOf + ".csv");
    } catch {
      report("Could not export the routing decisions.");
    }
  };

  function saveReceipt(quoteOnly) {
    try {
      const name = quoteOnly ? "flux-quote-only" : "flux-latency";
      downloadJSON(
        executionReceipt(trials, { quoteOnly }),
        [name, frame.asset, frame.side, trials[0].frame.asOf].join("-") + ".json",
      );
    } catch (error) {
      if (!quoteOnly && error instanceof RangeError) {
        $("receiptFallback").hidden = false;
        $("quoteReceipt").focus();
      } else report("Could not export the order books.");
    }
  }
  json.onclick = () => saveReceipt(false);
  $("quoteReceipt").onclick = () => saveReceipt(true);
  $("reviewRun").onclick = () => reviewRun(trials, selected);

  function lockControls(locked) {
    for (const button of [json, download, $("policyCSV"), $("quoteReceipt"), $("reviewRun")])
      button.disabled = locked || !trials.length;
    count.disabled = $("latencyInputs").disabled = locked;
    $("venueMode").disabled = $("sweepMode").disabled = locked;
  }

  run.onclick = async () => {
    if (active) return stop();
    if (!current && !sweepMode) return;
    const limit = Number(count.value);
    if (![1, 10, 30].includes(limit)) return;
    markPrevious();
    const observed = [];
    $("latencyAnnouncement").textContent = "";
    const controller = new AbortController();
    active = controller;
    run.textContent = "Stop";
    lockControls(true);
    try {
      if (sweepMode) {
        status.textContent = "Observing for 2 seconds…";
        const samples = await measureHorizons(pool, settings, controller.signal);
        if (!isOpen() || controller.signal.aborted) return;
        beginResults(samples);
        selectBar = plotSweep(trials, inspect);
        inspect(horizons.indexOf(250));
        describeResults();
        report("7 delays · Same quote", "At 250 ms, " + $("latencyVerdict").textContent);
        return;
      }
      // Only active venues affect the trial duration.
      const delays = perVenue((id) => (enabled.includes(id) ? current[id] : 0));
      while (observed.length < limit) {
        status.textContent = `Testing ${observed.length + 1} of ${limit}…`;
        const trial = await measureTrial(pool, { ...settings, delays }, controller.signal);
        if (!isOpen() || controller.signal.aborted) break;
        observed.push(trial);
        if (observed.length === 1) beginResults(observed);
        describeResults(limit);
        inspect(pinned ?? observed.length - 1);
      }
      if (isOpen()) {
        const outcome =
          limit === 1
            ? $("latencyVerdict").textContent
            : $("batchPaired").textContent + ". " + $("batchCounts").textContent;
        report(`${observed.length} of ${limit} observed`, outcome);
      }
    } catch (error) {
      if (!isOpen()) return;
      if (error.name !== "AbortError") report(error.message);
      else report(sweepMode ? "Sweep stopped" : `Stopped · ${observed.length} of ${limit} observed`);
    } finally {
      active = null;
      if (isOpen()) {
        lockControls(false);
        run.textContent = "Run again";
      }
    }
  };
}
