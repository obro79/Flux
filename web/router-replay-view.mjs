import { openStep } from "./router-step.mjs";
import { scenarioHash } from "./replay-link.mjs";
import { fitSheetToKeyboard } from "./sheet-viewport.mjs";
import { editReplayRates } from "./router-fee-editor.mjs";
import { isSweep, simulateScenario } from "./router-replay-scenario.mjs";
import { downloadCSV, downloadJSON } from "./capture.mjs";
import { icon, mark, venues } from "./marks.mjs";
import { horizons } from "./router-experiment.mjs";
import { referenceFees } from "./router-fees.mjs";
import { latencyHeader, latencyResults } from "./router-latency-content.mjs";
import { executionReceipt, replayTrial } from "./router-receipt.mjs";
import { showBatch, showTrial } from "./router-results.mjs";
import { ids, perVenue } from "./router-settings.mjs";
import { plotSweep } from "./router-sweep.mjs";
import { trialCSV } from "./router-trials.mjs";
import { policyCSV } from "./router-policy-trials.mjs";
import { replayFinding, showPolicy } from "./router-comparison.mjs";

const $ = (id) => document.getElementById(id);
const label = (frame) => new Date(frame.asOf).toISOString().slice(0, 10);
const active = (frame) => ids.filter((id) => frame.snapshot[id].state !== "excluded");

export function reviewRun(trials, selected) {
  try {
    openStep({
      id: "returnToTest",
      opener: $("reviewRun"),
      label: "Back to latency test",
      description: "replaySource replayScope",
    }, () => displayRun(trials, { inline: true, selected }));
  } catch {
    $("latencyState").textContent = "Could not reopen these books.";
  }
}

function withRates(original, fees) {
  // Re-plan at decision time only. No arrival price determines the split.
  return original.map(({ frame, delays, arrivals, elapsedMs, history }) =>
    replayTrial({ ...frame, fees, delays, arrivals, elapsedMs, history }),
  );
}

function mixedControls(available, mix, frame) {
  const fields = available.map((id) => {
    const selected = mix.enabled.includes(id);
    const options = horizons.map(
      (ms) =>
        `<option value="${ms}" ${selected && mix.delays[id] === ms ? "selected" : ""}>${ms.toLocaleString("en-US")} ms</option>`,
    );
    return `<label>
      <span><i class="venue">${mark(id)}</i>${venues[id]}</span>
      <small>${frame.fees[id]} bps</small>
      <select class="desk-select" data-mix="${id}" aria-label="${venues[id]} simulated delay">
        ${options.join("")}
        <option value="off" ${selected ? "" : "selected"} ${selected && mix.enabled.length === 2 ? "disabled" : ""}>Exclude</option>
      </select></label>`;
  });
  return `<section class="mix-delays">
      <div class="trial-heading"><strong>Delay by exchange</strong><button id="mixReset">Back to sweep</button></div>
      <div class="delay-fields">${fields.join("")}</div>
      <p>Each leg uses the book recorded at its selected delay. Excluding a venue replans the order. Keep at least two.</p>
    </section>`;
}

function bindDownloads(trials, filename) {
  const error = $("replayDownloadError");
  function bind(format, serialize, download, description) {
    const button = $("latency" + format);
    button.disabled = false;
    button.title = description;
    button.setAttribute("aria-label", description);
    button.onclick = () => {
      error.textContent = "";
      try {
        download(serialize(trials), filename + "." + format.toLowerCase());
      } catch {
        error.textContent = `Could not start the ${format} download. Try again or choose the other format.`;
      }
    };
  }
  bind("JSON", executionReceipt, downloadJSON, "Download JSON with books and settings");
  bind("CSV", trialCSV, downloadCSV, "Download CSV with Quote only results");
  $("policyCSV").onclick = () => {
    error.textContent = "";
    try {
      downloadCSV(policyCSV(trials), filename + "-compare.csv");
    } catch {
      error.textContent = "Could not download the comparison. Try again.";
    }
  };
}

function shareRecording(currentHash) {
  const copy = document.createElement("button");
  const field = $("manualReplayLink");
  const status = $("replayCopied");
  let request = 0;
  copy.id = "copyReplay";
  copy.title = "Copy link with these fees and delays";
  copy.setAttribute("aria-label", copy.title);
  copy.innerHTML = `<i>${icon("link")}</i>`;
  $("latencyCSV").after(copy);
  function clear() {
    request++;
    field.hidden = true;
    field.value = "";
    status.textContent = "";
    copy.removeAttribute("data-copied");
  }
  copy.onclick = async () => {
    clear();
    const token = request;
    const url = location.origin + "/study.html" + currentHash();
    try {
      await navigator.clipboard.writeText(url);
      if (token !== request || !copy.isConnected) return;
      copy.setAttribute("data-copied", "");
      status.textContent = "Replay link copied.";
      setTimeout(() => {
        if (token === request) clear();
      }, 1800);
    } catch {
      if (token !== request || !copy.isConnected) return;
      field.value = url;
      field.hidden = false;
      field.focus();
      field.select();
    }
  };
  return clear;
}

export function displayRun(original, { example, scenario, inline = false, selected } = {}) {
  const sweep = isSweep(original);
  const paired = Boolean(original[0].decision);
  const first = original[0].frame;
  const available = ids.filter((id) => first.snapshot[id].state === "open");
  let index = selected ?? scenario?.index ?? (sweep ? horizons.indexOf(1000) : 0);
  let mix = scenario?.mix ?? null;
  let mode = scenario?.fees ? "custom" : "original";
  const profiles = { original: first.fees, entry: referenceFees, zero: perVenue(() => 0), custom: scenario?.fees };

  function editRates(opener, enabled) {
    openStep({
      id: "returnToReplay",
      opener,
      label: "Back to replay",
      description: "feeGuidance",
    }, (restore) => {
      const fees = profiles.custom ?? profiles[mode];
      editReplayRates({ fees, enabled }, (next) => {
        restore();
        profiles.custom = next;
        mode = "custom";
        render('[data-reprice="custom"]');
      });
    });
  }

  function render(focus) {
    const fees = profiles[mode];
    const trials = mix
      ? [simulateScenario(original, { ...mix, fees })]
      : mode === "original"
        ? original
        : withRates(original, fees);
    const frame = trials[0].frame;
    const enabled = active(frame);
    const changed = mix !== null || mode !== "original";
    const source = inline
      ? "This test’s original books stay fixed. Changes here apply only to the replay."
      : example && paired
      ? "Separate BTC example"
      : example
      ? "Fixed example · Active fees at capture. Study filters do not apply."
      : "Saved results matched the books on this device. File source unverified.";
    const state = changed ? "Recalculated scenario" : inline ? "This run" : example ? "Recorded books" : "Local file";
    const legend = enabled.map(
      (id) => `<span><i class="venue">${mark(id)}</i>${venues[id]} · ${frame.fees[id]} bps</span>`,
    );
    const wasOpen = $("latencyEvidence")?.open;
    $("sheetBody").innerHTML = `<section id="latencyPanel" data-replay>
      <span id="replayStatus" class="sr" role="status"></span>
      ${latencyHeader(frame, enabled)}
      ${example ? '<span class="sr" id="replayCopied" role="status"></span><input readonly id="manualReplayLink" aria-label="Select and copy the replay link" hidden>' : ""}
      <div id="replayDownloadError" role="alert"></div>
      <p id="replaySource"><strong>${state}</strong> · <span id="replayDate">${label(frame)}</span> UTC${paired && example ? " · " : "<br>"}${source}</p>
      ${paired ? '<div class="replay-finding"><strong id="replayResult"></strong><span id="replayAllocation"></span></div>' : ""}
      <div class="test-mode" role="group" aria-label="Reprice the recorded books">
        <button data-reprice="original">${example ? "Active fees" : inline ? "Run fees" : "Saved fees"}</button>
        <button data-reprice="entry">Entry fees</button>
        <button data-reprice="zero">Zero fees</button>
        <button data-reprice="custom" aria-label="Edit custom replay fees">Custom</button>
      </div>
      ${mix ? mixedControls(available, mix, frame) : `<div class="sweep-fees">${legend.join("")}</div>`}
      ${latencyResults(frame, enabled)}
      <p id="replayNote"></p>
      <p id="replayScope">Read-only simulation. ${paired
        ? "Both routes use the books available at the original decision."
        : "This file lacks the price history needed for Latency aware."} No orders were sent.</p>
      ${example && paired ? "<p>This example is separate from the benchmark. It was selected because the strategies disagreed before arrival, regardless of the outcome. As recorded, it shows a loss avoided at 1 s. In both benchmark recordings a switch missed a gain more often.</p>" : ""}
      ${example && !paired ? "<p>As recorded, this order lost to one exchange at 1 s. In the study, 166 of 5,921 orders of this size, side and fee tier did.</p>" : ""}
      <p>Changing fees replans the order at the original quote. Positive slippage means a worse fill.</p>
    </section>`;
    if (example && mode === "original") {
      document.querySelector(".test-intro > span").textContent = `Active fees · ${enabled.length} venues`;
    }
    $("latencyEvidence").open = Boolean(wasOpen);
    for (const button of document.querySelectorAll("[data-reprice]")) {
      button.setAttribute("aria-pressed", button.dataset.reprice === mode);
      button.onclick = () => {
        if (button.dataset.reprice === "custom") return editRates(button, enabled);
        if (mode === button.dataset.reprice) return;
        mode = button.dataset.reprice;
        render('[data-reprice][aria-pressed="true"]');
      };
    }
    bindDownloads(trials, `flux-${frame.asset}-${frame.asOf}-${mode}${mix ? "-scenario" : ""}`);
    const resetCopy = example
      ? shareRecording(() => scenarioHash(example, { index, mix, fees: mode === "original" ? null : fees }))
      : null;
    function announce() {
      resetCopy?.();
      const trial = trials[mix ? 0 : index];
      showPolicy(trials, trial, sweep && !mix);
      if (paired) {
        const { headline, split } = replayFinding(trial);
        $("replayResult").textContent = headline;
        $("replayAllocation").textContent = split;
      }
      $("replayStatus").textContent = [
        state,
        ...(paired ? [$("replayResult").textContent] : []),
        $("latencyTrial").textContent,
        $("latencyVerdict").textContent,
        ...(paired ? [$("policyWhy").textContent] : []),
      ].map((text) => text.replace(/\.$/, "")).join(". ");
    }
    if (mix) {
      $("mixReset").onclick = () => {
        mix = null;
        render("#mixDelays");
      };
      for (const input of document.querySelectorAll("[data-mix]")) {
        const id = input.dataset.mix;
        input.onchange = () => {
          if (input.value !== "off") mix.delays[id] = Number(input.value);
          mix.enabled = available.filter((key) =>
            key === id ? input.value !== "off" : mix.enabled.includes(key),
          );
          render('[data-mix="' + id + '"]');
        };
      }
      showTrial(trials[0]);
      $("latencyTrial").textContent = "Custom delays";
      $("replayNote").textContent = "Downloads include only these venue delays.";
      announce();
    } else if (sweep) {
      const action = document.createElement("button");
      action.id = "mixDelays";
      action.textContent = "Set venue delays";
      action.disabled = available.length < 2;
      action.onclick = () => {
        mix = { enabled: available, delays: perVenue(() => horizons[index]) };
        render("[data-mix]");
      };
      document.querySelector("#sweepResults .trial-heading span").replaceWith(action);
      const select = plotSweep(trials, inspect);
      function inspect(i) {
        index = i;
        showTrial(trials[i]);
        $("latencyTrial").textContent = "At " + horizons[i].toLocaleString("en-US") + " ms";
        select(i);
        announce();
      }
      inspect(index);
      $("replayNote").textContent = "Downloads cover all seven delays for this decision.";
    } else {
      function inspect(i) {
        index = i;
        const trial = trials[i];
        showTrial(trial);
        $("latencyTrial").textContent = trial.elapsedMs == null ? "Simulated delays" : "Trial " + (i + 1);
        showBatch(trials, i, inspect);
        $("replayDate").textContent = label(trial.frame);
        announce();
        $("replayNote").textContent =
          "Order delays in ms · " + enabled.map((id) => venues[id] + " " + trial.delays[id]).join(" · ");
      }
      inspect(index);
    }
    if (focus) document.querySelector(focus)?.focus();
  }
  render();
  $("sheetTitle").textContent = paired ? "Routing replay" : "Quote only replay";
  $("sheet").scrollTop = 0;
  if (!inline) {
    $("sheet").showModal();
    fitSheetToKeyboard($("sheet"));
  }
}
