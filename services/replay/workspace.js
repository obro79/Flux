"use strict";

// A new import is parsed in full before replacing the current replay.
function setTape(next, windowSeconds, selection = 0) {
  pause();
  markets = next;
  grace = windowSeconds;
  $("market").replaceChildren();
  for (const [i, item] of markets.entries()) {
    $("market").add(new Option(item.product + " · " + item.exchange, i));
  }
  $("market").value = String(selection);
  loadMarket(selection);
}

function openTrades(text, referenceText, fileLabel, referenceLabel, synthetic = false) {
  const next = FluxTape.read(text, 5);
  if (!next.length) throw new Error("The trade CSV has a header but no trades.");
  if (next.length > 500) throw new Error("Choose a file with at most 500 markets for browser replay.");
  const reference = referenceText == null ? null : FluxCompare.read(referenceText);
  addIndicators(next);
  sample = false;
  exampleLoaded = synthetic;
  sourceName = fileLabel;
  setTape(next, 5);
  $("checkDemo").hidden = true;
  audit.reset(reference, referenceLabel);
  showPage(reference ? "audit" : "replay");
}

function showPage(name) {
  document.querySelector('[data-page="' + name + '"]').click();
}

function exampleInputs() {
  return [checkExample.trades, checkExample.reference, "Synthetic example", "reference.csv", true];
}

function openCheckExample() {
  openTrades(...exampleInputs());
}

function inspectTrade(marketIndex, eventIndex) {
  showPage("replay");
  $("market").selectedIndex = marketIndex;
  loadMarket(marketIndex);
  seek(eventIndex);
  $("seek").focus({ preventScroll: true });
  $("decision").scrollIntoView({ block: "nearest" });
}

function restoreReport() {
  sample = originalReport.sample;
  exampleLoaded = false;
  sourceName = sample ? "Synthetic data" : "CSV replay";
  setTape(originalReport.markets, originalReport.grace);
  $("checkDemo").hidden = false;
  audit.reset();
  showPage("replay");
}

$("market").onchange = (e) => loadMarket(Number(e.target.value));
renderEvidence(evidence);
restoreReport();
