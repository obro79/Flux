import { icon, mark } from "./marks.mjs";
import { checkedOn, referenceFees, schedules, takerBps } from "./router-fees.mjs";
import { ids, parseRate, perVenue } from "./router-settings.mjs";
import { chooseTier, customRate, tierLabel } from "./router-tier.mjs";

function row(id, fees, enabled, replay) {
  const { product, source } = schedules[id];
  return `<section class="fee-row" ${replay && !enabled.includes(id) ? "hidden" : ""}>
    <label class="fee-enabled" ${replay ? "hidden" : ""}>
      <input type="checkbox" data-enabled="${id}" aria-label="Include ${product}" ${enabled.includes(id) ? "checked" : ""} ${replay ? "disabled" : ""}>
    </label>
    <a href="${source}" target="_blank" rel="noopener noreferrer" title="Open ${product} fee schedule">
      <i class="venue">${mark(id)}</i>${product}<i>${icon("external")}</i></a>
    <button type="button" data-tier="${id}" aria-haspopup="dialog" aria-expanded="false">
      <span></span><i>${icon("down")}</i>
    </button>
    <label class="rate-entry"><input data-route-fee="${id}" type="text" inputmode="decimal"
      aria-label="${product} fee in basis points" aria-describedby="feeGuidance" value="${fees?.[id] ?? ""}" autocomplete="off"> bps</label>
    <span class="rate-note" id="feeNote-${id}" hidden></span>
  </section>`;
}

function editor(settings, replay = false) {
  return `<form id="feeEditor" ${replay ? "data-replay-rates" : ""}>
    <div class="fee-scroll">
    ${!settings.fees ? '<p id="feeWarning" class="fee-warning">Invalid fees. Pick a preset or enter rates.</p>' : ""}
    ${!settings.enabled ? '<p id="venueWarning" class="fee-warning">Invalid venues. Select two or more.</p>' : ""}
    <p>${
      replay
        ? "Set the fees for this replay. Books and arrival times stay fixed."
        : 'Set each venue’s 30-day volume or fee. <span class="fee-hint">Presets apply to all venues.</span>'
    }</p>
    <div class="fee-presets" role="group" aria-label="Fee presets">
      <button id="entryFees" type="button" data-volume="0">Entry</button>
      <button type="button" data-volume="100000">$100K</button>
      <button type="button" data-volume="1000000">$1M</button>
      <button type="button" id="resetFees">Zero fees</button>
    </div>
    <div class="fee-head"><span>Exchange</span><span>30-day volume</span><span>Taker fee</span></div>
    ${ids.map((id) => row(id, settings.fees, settings.enabled ?? [], replay)).join("")}
    <p id="feeGuidance">10 bps = 0.10%. ${replay ? "The original rates stay available." : "Shared links include your fee settings."}</p>
    <details><summary>Sources and eligibility · ${checkedOn}</summary>
      <p>Exchange names link to the published schedules. Flux treats each volume threshold as the start of a tier. Bitstamp uses standard spot rates. Coinbase Exchange and Coinbase Advanced have different pricing.</p>
      <p>These are standard spot scenarios. Pair discounts, account benefits and regional limits can change your rate. Bitfinex restricts US customers. Turn off venues you cannot use.</p>
    </details>
    </div>
    <div class="fee-submit"><span id="feeSelection" role="status"></span><button id="applyFees" type="submit">${replay ? "Reprice" : "Apply fees"}</button></div>
  </form>`;
}

const $ = (id) => document.getElementById(id);

// Some decimal keyboards offer only a comma. Keep URL separators unambiguous
// by accepting it only in the form, before the strict rate parser runs.
const inputRate = (input) => parseRate(input.value.replace(",", "."));

export function editReplayRates(settings, apply) {
  $("sheetTitle").textContent = "Replay fees";
  $("sheetBody").innerHTML = editor(settings, true);
  bindEditor(settings, ({ fees }) => apply(fees));
}

export function editFees(showSheet, settings, apply) {
  showSheet("Fees & venues", editor(settings));
  // Share the last applied rates, never unfinished edits.
  history.replaceState(null, "", "#fees");
  bindEditor(settings, (next) => {
    $("sheet").close();
    apply(next);
  });
}

function bindEditor(settings, apply) {
  const form = $("feeEditor");
  const editable = form.hasAttribute("data-replay-rates") ? settings.enabled : ids;
  const fields = perVenue((id) => ({
    check: form.querySelector(`[data-enabled="${id}"]`),
    tier: form.querySelector(`[data-tier="${id}"]`),
    input: form.querySelector(`[data-route-fee="${id}"]`),
    note: $("feeNote-" + id),
    saved: settings.fees?.[id] ?? referenceFees[id],
    custom: customRate(id, settings.fees?.[id]),
  }));

  function validate() {
    const fees = perVenue((id) => inputRate(fields[id].input));
    const enabled = ids.filter((id) => fields[id].check.checked);
    for (const id of ids) {
      const { input, tier, check, note, saved } = fields[id];
      const missing = fees[id] == null;
      const invalid = missing && check.checked;
      const fallback = missing && !check.checked && input.value !== "";
      note.hidden = !invalid && !fallback;
      note.textContent = invalid
        ? "Use 0–1,000 bps with up to two decimals."
        : fallback
          ? "Off. Shared links keep " + saved + " bps."
          : "";
      input.setAttribute("aria-invalid", invalid);
      input.setAttribute("aria-describedby", invalid ? note.id : "feeGuidance");
      input.disabled = tier.disabled = !check.checked;
      const label = input.value === "" ? "Choose tier" : tierLabel(id, fees[id]);
      tier.firstElementChild.textContent = label;
      tier.setAttribute("aria-label", schedules[id].product + " 30-day volume, " + label);
    }
    const invalid = enabled.find((id) => fees[id] == null);
    if (enabled.length >= 2) $("venueWarning")?.remove();
    if (!invalid && (enabled.length >= 2 || editable.every((id) => fees[id] != null)))
      $("feeWarning")?.remove();
    for (const button of form.querySelectorAll(".fee-presets button")) {
      const match = editable.every(
        (id) => fees[id] === (button.id === "resetFees" ? 0 : takerBps(id, Number(button.dataset.volume))),
      );
      button.setAttribute("aria-pressed", match);
    }
    const status = $("feeSelection");
    const blocked = Boolean(invalid) || enabled.length < 2;
    let message = enabled.length + " of 4 venues";
    if (enabled.length < 2) message = "Choose at least two venues.";
    else if (invalid) message = "Check the " + schedules[invalid].product + " rate.";
    if (status.textContent !== message) status.textContent = message;
    status.toggleAttribute("data-error", blocked);
    $("applyFees").disabled = blocked;
    return { fees, enabled };
  }

  for (const id of ids) {
    const field = fields[id];
    const { input, tier, check } = field;
    input.oninput = validate;
    input.onchange = () => {
      const rate = inputRate(input);
      field.saved = rate ?? field.saved;
      // A preset is reversible while this editor is open. Do not persist
      // these per-venue drafts in a URL or across separate visits.
      field.custom = customRate(id, rate) ?? field.custom;
    };
    check.onchange = validate;
    tier.onclick = (event) => {
      const rate = inputRate(input);
      const custom = customRate(id, rate) ?? field.custom;
      chooseTier(tier, { id, rate, custom, pointer: event.detail > 0 }, (value) => {
        const selected = value === "" ? custom : Number(value);
        if (selected != null) {
          input.value = selected;
          field.saved = selected;
        }
        validate();
        if (value === "") {
          input.focus();
          input.select();
        }
      });
    };
    tier.onkeydown = (event) => {
      if (event.altKey || event.ctrlKey || event.metaKey) return;
      if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        tier.click();
      }
    };
  }
  for (const button of form.querySelectorAll(".fee-presets button")) {
    button.onclick = () => {
      for (const id of editable) {
        const rate = button.id === "resetFees" ? 0 : takerBps(id, Number(button.dataset.volume));
        fields[id].saved = rate;
        fields[id].input.value = rate;
      }
      validate();
    };
  }
  form.onsubmit = (event) => {
    event.preventDefault();
    const next = validate();
    if ($("applyFees").disabled) return;
    // Only the shared link needs a saved fallback for disabled venues.
    // Blank drafts must never look like selected fee tiers or presets.
    for (const id of ids) next.fees[id] ??= fields[id].saved;
    apply(next);
  };
  validate();
}
