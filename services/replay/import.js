"use strict";

async function readCSVFile(file) {
  if (!file.size) throw new Error(file.name + " is empty. Choose a CSV with data.");
  if (file.size > 16 * 1024 * 1024) throw new Error(file.name + " exceeds 16 MiB. Choose a smaller file.");
  let bytes;
  try {
    bytes = await file.arrayBuffer();
  } catch {
    throw new Error("Could not read " + file.name + ". Choose the file again.");
  }
  try {
    const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
    if (text.includes("\0")) throw new Error();
    return text;
  } catch {
    throw new Error("Save " + file.name + " as a UTF-8 CSV and try again.");
  }
}

(() => {
  const dialog = $("csv");
  const run = $("importRun");
  const error = $("importError");
  let busy = false;
  let generation = 0;

  function update() {
    run.disabled = busy || !trades.file;
    run.textContent = busy ? "Reading…" : candles.file ? "Compare candles" : "Open replay";
    for (const id of ["tryExample", "restoreReport", "tradesDrop", "candlesDrop", "clearCandles"]) {
      $(id).disabled = busy;
    }
    $("clearCandles").hidden = !candles.file;
  }

  function showError(message) {
    error.textContent = message;
    error.scrollIntoView({ block: "nearest" });
  }

  function fileSlot(prefix) {
    const input = $(prefix + "File");
    const drop = $(prefix + "Drop");
    const name = $(prefix + "Name");
    const prompt = name.textContent;
    const slot = { file: null, select };

    function select(file) {
      slot.file = file;
      name.textContent = file ? file.name : prompt;
      drop.classList.toggle("chosen", Boolean(file));
      input.value = "";
      error.textContent = "";
      update();
    }

    drop.onclick = () => input.click();
    input.onchange = () => {
      if (input.files.length) select(input.files[0]);
    };
    drop.ondragover = (event) => {
      event.preventDefault();
      if (!busy) drop.classList.add("dragging");
    };
    drop.ondragleave = () => drop.classList.remove("dragging");
    drop.ondrop = (event) => {
      event.preventDefault();
      drop.classList.remove("dragging");
      if (busy) return;
      const files = event.dataTransfer.files;
      if (files.length !== 1) {
        showError("Drop one CSV at a time into its matching box.");
        return;
      }
      select(files[0]);
    };
    return slot;
  }

  const trades = fileSlot("trades");
  const candles = fileSlot("candles");
  $("clearCandles").onclick = () => {
    candles.select(null);
    $("candlesDrop").focus();
  };

  // A dismissed dialog may still have an outstanding file read.
  async function load(action) {
    const request = ++generation;
    busy = true;
    error.textContent = "";
    update();
    try {
      const args = await action();
      if (request !== generation || !dialog.open) return;
      if (args) openTrades(...args);
      else restoreReport();
      dialog.close();
    } catch (exception) {
      if (request === generation && dialog.open) showError(exception.message);
    } finally {
      if (request === generation) {
        busy = false;
        update();
      }
    }
  }

  run.onclick = () =>
    load(async () => {
      const tradeFile = trades.file;
      const reference = candles.file;
      const text = await readCSVFile(tradeFile);
      const referenceText = reference ? await readCSVFile(reference) : null;
      return [text, referenceText, tradeFile.name, reference?.name ?? null];
    });
  $("tryExample").onclick = () => load(exampleInputs);
  $("restoreReport").onclick = () => load(() => null);
  $("template").onclick = () => save("trades.csv", exampleCSV);
  $("own").onclick = () => {
    pause();
    generation++;
    busy = false;
    trades.select(null);
    candles.select(null);
    dialog.showModal();
  };
  $("dismiss").onclick = () => dialog.close();
  dialog.ondragover = dialog.ondrop = (event) => event.preventDefault();
})();
