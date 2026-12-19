const LIMIT = 4096;
const HEADER = "exchange,product_id,trade_id,time,price,size,side,received_at";

// Quoting protects the CSV structure. The apostrophe keeps spreadsheet formulas inert.
function cell(value) {
  let text = String(value);
  if (/^[\s\u0000-\u001f]*[=+\-@＝＋－＠]|^[\t\r\n]/.test(text)) text = "'" + text;
  return /[",\r\n]/.test(text) ? '"' + text.replaceAll('"', '""') + '"' : text;
}

function capture(trades) {
  const count = Math.min(trades.length, LIMIT);
  if (!count) throw new Error("No trades yet. Wait for a live trade and try again.");

  const rows = [HEADER];
  let adjusted = 0;
  // LiveStore returns newest first. Preserve arrival order even for delayed ticks.
  for (let i = count - 1; i >= 0; i--) {
    const { venue, asset, id, time, received, price, size, side } = trades[i];
    if (received < time) adjusted++;
    rows.push(
      [
        venue,
        asset + "-USD",
        id,
        new Date(time).toISOString(),
        price,
        size,
        side,
        new Date(Math.max(time, received)).toISOString(),
      ]
        .map(cell)
        .join(","),
    );
  }
  return { csv: rows.join("\r\n") + "\r\n", count, adjusted };
}

export function tradesCSV(trades) {
  return capture(trades).csv;
}

function downloadText(text, type, filename) {
  const link = document.createElement("a");
  link.href = URL.createObjectURL(new Blob([text], { type }));
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 3000);
}

export function downloadCSV(csv, filename) {
  downloadText(csv, "text/csv;charset=utf-8", filename);
}

export function downloadJSON(json, filename) {
  downloadText(json, "application/json;charset=utf-8", filename);
}

export function saveReplay(trades, label) {
  const { csv, count, adjusted } = capture(trades);
  try {
    sessionStorage.setItem("flux.replay.v1", JSON.stringify({ csv, label, adjusted }));
  } catch (cause) {
    throw new Error("Session storage is full or unavailable. Download the CSV and open it in Replay.", {
      cause,
    });
  }
  return count;
}
