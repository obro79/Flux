import { MAX_RECEIPT_BYTES, verifyReceipt } from "./router-receipt.mjs";
import { displayRun } from "./router-replay-view.mjs";
import { readScenario, recording, ScenarioError } from "./replay-link.mjs";
import { ids } from "./router-settings.mjs";

const $ = (id) => document.getElementById(id);
const active = (frame) => ids.filter((id) => frame.snapshot[id].state !== "excluded");

function homogeneous(trials) {
  const key = ({ frame }) =>
    JSON.stringify([frame.asset, frame.quantity, frame.side, frame.fees, active(frame)]);
  const first = key(trials[0]);
  return trials.every((t) => key(t) === first);
}

export function attachReceiptViewer() {
  const input = $("openReceipt");
  const sheet = $("sheet");
  const exampleError = document.createElement("p");
  exampleError.id = "exampleError";
  exampleError.hidden = true;
  exampleError.setAttribute("role", "alert");
  $("pairedReplay").parentElement.after(exampleError);
  sheet.setAttribute("aria-describedby", "replaySource replayScope");
  let current = 0;
  let pending;
  let mounted = false;
  let navigating = false;
  async function open(file, hash = "#replay") {
    const request = ++current;
    // A new file can be chosen in the frame before the previous close
    // event clears its fragment. Never let that cleanup erase a new view.
    if (mounted && !sheet.open) {
      await new Promise((resolve) => sheet.addEventListener("close", resolve, { once: true }));
      if (request !== current) return;
    }
    const startedAt = location.hash;
    const kind = recording(hash);
    const paired = kind === "decision";
    const opener = file ? $("openFile") : $(paired ? "pairedReplay" : "studyReplay");
    const error = file ? $("receiptError") : exampleError;
    $("receiptError").hidden = exampleError.hidden = true;
    error.textContent = "";
    pending?.removeAttribute("aria-busy");
    pending = opener;
    opener.setAttribute("aria-busy", "true");
    try {
      const scenario = file ? null : readScenario(hash);
      let text;
      if (file) {
        if (file.size > MAX_RECEIPT_BYTES) throw new Error("Choose a Router JSON file of 2 MiB or less.");
        try {
          text = await file.text();
        } catch {
          throw new Error("Could not read this file. Check access and open it again.");
        }
      } else {
        const response = await fetch(paired ? "/router-decision-example.json" : "/router-example.json");
        if (!response.ok) throw new Error("Recorded order unavailable.");
        text = await response.text();
      }
      if (request !== current || location.hash !== startedAt) return;
      let trials;
      try {
        trials = verifyReceipt(text);
      } catch (e) {
        if (e instanceof SyntaxError) throw new Error("Invalid JSON. Open a JSON file saved by Router.");
        throw new Error(`Could not verify this file. ${e.message}. Open the original Router JSON.`);
      }
      if (!homogeneous(trials)) throw new Error("Use one market, side, size and fee setup per file.");
      displayRun(trials, { example: file ? null : kind, scenario });
      mounted = true;
      if (!file) history.replaceState(null, "", location.search + hash);
    } catch (e) {
      if (request !== current || location.hash !== startedAt) return;
      error.textContent = file || e instanceof ScenarioError
        ? e.message
        : "Could not load the recorded order. Check your connection and retry the example.";
      if (!file) opener.closest(".study-caption, .study-files").after(error);
      error.hidden = false;
      opener.focus({ preventScroll: true });
      error.scrollIntoView({ block: "center" });
    } finally {
      if (request === current) opener.removeAttribute("aria-busy");
    }
  }
  $("openFile").onclick = () => input.click();
  input.onchange = () => {
    const file = input.files?.[0];
    if (file) open(file);
    input.value = "";
  };
  $("studyReplay").onclick = () => open(null);
  $("pairedReplay").onclick = () => open(null, "#decision");
  $("close").onclick = () => sheet.close();
  sheet.onclick = (event) => {
    if (event.target !== sheet) return;
    const box = sheet.getBoundingClientRect();
    if (
      event.clientX < box.left ||
      event.clientX > box.right ||
      event.clientY < box.top ||
      event.clientY > box.bottom
    )
      sheet.close();
  };
  // Back/Forward can move between recordings without loading a new page.
  // The old dialog's close event is asynchronous. Let it clean up its own
  // editor and listeners before the next recording mounts in the same sheet.
  function followLocation() {
    ++current;
    pending?.removeAttribute("aria-busy");
    exampleError.hidden = true;
    if (mounted) {
      navigating = true;
      $("tierPicker")?.close();
      sheet.close();
    } else if (recording(location.hash)) open(null, location.hash);
  }
  sheet.onclose = () => {
    mounted = false;
    $("sheetBody").replaceChildren();
    if (navigating) {
      navigating = false;
      followLocation();
    } else if (recording(location.hash)) {
      history.replaceState(null, "", location.pathname + location.search);
    }
  };
  window.addEventListener("hashchange", followLocation);
  followLocation();
}
