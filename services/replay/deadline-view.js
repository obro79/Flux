"use strict";

(() => {
  const dialog = $("deadlineDialog");
  const trigger = $("inspectDeadline");
  const preview = $("previewGrace");
  const result = $("graceResult");

  function offsetText(micros) {
    if (micros === 0) return "Exactly at the deadline";
    const n = Math.abs(micros);
    const duration = n < 1000 ? n + " µs" : n < 1e6 ? n / 1000 + " ms" : n / 1e6 + " s";
    return duration + (micros > 0 ? " past the deadline" : " before the deadline");
  }

  function fillClock(info, event) {
    const day = event.time.slice(0, 10);
    const stamp = (iso) => {
      const [date, time] = iso.split("T");
      return (date === day ? "" : date + " ") + time.replace(/(\.000)?Z$/, "");
    };
    $("deadlineOrigin").textContent = sample || exampleLoaded ? "Synthetic example" : sourceName;
    $("deadlineContext").textContent =
      market.product + " · " + market.exchange + " · Line " + format(event.row) + " · " + day + " UTC";
    $("deadlineReason").textContent = offsetText(info.offsetMicros);
    $("deadlineReason").className = event.status === "late" ? "late" : "";
    $("receiptTime").textContent = stamp(event.arrival);
    $("minuteEndTime").textContent = stamp(info.minuteEnd);
    $("graceTime").textContent = "(+" + grace + "s)";
    $("deadlineTime").textContent = stamp(info.deadline);
    $("watermarkTime").textContent = stamp(info.watermark);
    const origin = "Line " + format(info.watermarkRow);
    $("watermarkSource").textContent =
      info.watermarkRow === event.row
        ? "This trade set the watermark."
        : origin + " (" + info.exchange + " · " + info.product + ") set the watermark before this trade.";
    const repeat = info.firstRow !== event.row;
    $("deadlineIdentity").hidden = !repeat;
    if (repeat) {
      $("deadlineIdentity").textContent =
        "Line " +
        format(info.firstRow) +
        " used this ID first in the same market and minute. Only the first version can count.";
    }
  }

  function comparison(event, current, alternative, seconds) {
    const table = document.createElement("table");
    table.createCaption().textContent = "Candle through line " + format(event.row);
    const header = table.createTHead().insertRow();
    for (const column of ["", grace + "s grace", seconds + "s grace"]) {
      const th = label("th", column);
      th.scope = "col";
      header.append(th);
    }
    const body = table.createTBody();
    const currentCandle = current.candle,
      nextCandle = alternative.candle;
    const fields = [
      ["Decision", event.status, alternative.status],
      ["Trades", currentCandle?.trades, nextCandle?.trades],
      ["Close", currentCandle?.close, nextCandle?.close],
      ["Volume", currentCandle?.volume, nextCandle?.volume],
      ["VWAP", currentCandle?.vwap, nextCandle?.vwap],
    ];
    for (const [name, before, after] of fields) {
      const row = body.insertRow();
      const heading = label("th", name);
      heading.scope = "row";
      row.append(heading);
      const render = (value) => {
        if (typeof value !== "number") return value ?? "—";
        return name === "Trades" || name === "Volume" ? compact(value) : fmtPrice(value);
      };
      const full = before !== after && render(before) === render(after);
      for (const value of [before, after]) {
        const cell = row.insertCell();
        cell.textContent = full ? String(value) : render(value);
        if (typeof value === "number") cell.title = String(value);
      }
      if (before !== after) row.className = "changed-value";
    }
    return table;
  }

  function setupPreview(info, event) {
    const late = event.status === "late";
    const seconds = late ? info.requiredGrace : info.requiredGrace - 1;
    result.replaceChildren();
    result.hidden = true;
    preview.hidden = seconds < 0 || seconds > 86400;
    preview.setAttribute("aria-expanded", "false");
    preview.textContent = "Preview " + format(seconds) + "s grace";
    $("deadlineAdvice").textContent =
      seconds < 0
        ? "This minute would still be open with zero grace."
        : seconds > 86400
          ? "Keeping this minute open needs " +
            format(seconds) +
            "s of grace, beyond the 86,400s replay limit."
          : format(info.requiredGrace) + "s is the shortest grace period that keeps the candle open.";
    if (preview.hidden) return;
    preview.onclick = () => {
      if (!result.hidden) {
        result.hidden = true;
        preview.setAttribute("aria-expanded", "false");
        preview.textContent = "Preview " + format(seconds) + "s grace";
        return;
      }
      try {
        const alternative = FluxDeadline.preview(markets, event, seconds);
        const note = label("p", "Preview only. Your replay and exports stay unchanged.");
        result.replaceChildren(comparison(event, info, alternative, seconds), note);
      } catch (error) {
        result.replaceChildren(label("p", "Preview unavailable. " + error.message));
      }
      result.hidden = false;
      preview.textContent = "Hide preview";
      preview.setAttribute("aria-expanded", "true");
      result.scrollIntoView({ block: "nearest" });
    };
  }

  trigger.onclick = () => {
    pause();
    const event = events[index];
    const info = FluxDeadline.inspect(markets, event, grace);
    if (!info) return;
    fillClock(info, event);
    setupPreview(info, event);
    dialog.showModal();
    dialog.scrollTop = 0;
  };
  $("closeDeadline").onclick = () => dialog.close();
  dialog.onclose = () => {
    preview.onclick = null;
    if (!trigger.hidden && !$("replay").hidden) trigger.focus();
  };
})();
