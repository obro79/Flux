"use strict";

const FluxCSV = (() => {
  // A byte limit alone still permits millions of tiny cells or one very wide record.
  const MAX_CHARS = 16 * 1024 * 1024;
  const MAX_FIELD = 128 * 1024;
  const MAX_COLUMNS = 256;
  const MAX_CELLS = 1_500_000;
  const MAX_ROWS = 50_000;

  function checkHeader(header, required) {
    const names = new Set(header);
    if (names.has("") || names.size !== header.length) {
      throw new Error("CSV column names must be unique and nonempty");
    }
    const missing = required.filter((name) => !names.has(name));
    if (missing.length) throw new Error("missing CSV columns: " + missing.join(", "));
    if (!header.length) throw new Error("missing CSV header");
  }

  function parse(text, required = []) {
    if (text.length > MAX_CHARS) throw new Error("CSV exceeds the browser size limit");
    const rows = [];
    let cells = 0;
    let line = 1;
    let pos = text.startsWith("\uFEFF") ? 1 : 0;

    function newline() {
      if (text[pos] !== "\r" && text[pos] !== "\n") return false;
      if (text[pos++] === "\r" && text[pos] === "\n") pos++;
      line++;
      return true;
    }

    function fail(reason) {
      throw new Error("CSV error on line " + line + ": " + reason);
    }

    function field() {
      const quoted = text[pos] === '"';
      if (quoted) pos++;
      const start = pos;
      while (pos < text.length) {
        if (pos - start > MAX_FIELD) fail("field too long");
        if (text[pos] === '"') {
          if (!quoted) fail("quote inside an unquoted field");
          if (text[pos + 1] === '"') {
            pos += 2;
            continue;
          }
          const value = text.slice(start, pos++).replaceAll('""', '"');
          return value.trim();
        }
        if (!quoted && /[,\r\n]/.test(text[pos])) break;
        if (!newline()) pos++;
      }
      if (quoted) fail("unterminated quoted field");
      if (pos - start > MAX_FIELD) fail("field too long");
      return text.slice(start, pos).trim();
    }

    function record() {
      const fields = [];
      if (newline()) return { row: line - 1, fields };
      while (true) {
        if (fields.length >= MAX_COLUMNS) fail("too many columns");
        if (++cells > MAX_CELLS) fail("too many cells");
        fields.push(field());
        if (text[pos] !== ",") break;
        pos++;
      }
      const row = line;
      if (pos < text.length && !newline()) fail("expected comma or newline after closing quote");
      return { row, fields };
    }

    const header = pos < text.length ? record().fields : [];
    checkHeader(header, required);
    while (pos < text.length) {
      if (rows.length >= MAX_ROWS) fail("browser replay supports at most 50,000 rows");
      rows.push(record());
    }
    return { header, rows };
  }

  // Keep fractional seconds separate from Date, which only stores milliseconds.
  const ISO = /^(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|([+-])(\d\d):?(\d\d))$/;
  function timestamp(value, name) {
    const invalid = () => new Error(name + " must be an ISO 8601 timestamp with Z or a UTC offset");
    const match = ISO.exec(value);
    if (!match) throw invalid();
    const [, date, time, fraction = "", , sign, hours = "00", minutes = "00"] = match;
    const local = date + "T" + time;
    const clock = new Date(local + "Z");
    // Date normalizes impossible dates such as February 30 and 24:00:00.
    if (!Number.isFinite(clock.getTime()) || !clock.toISOString().startsWith(local)) throw invalid();
    if (date.startsWith("0000") || Number(hours) > 23 || Number(minutes) > 59) throw invalid();
    const offset = (Number(hours) * 60 + Number(minutes)) * (sign === "-" ? -1 : 1);
    const utc = new Date(clock.getTime() - offset * 60_000);
    if (utc.getUTCFullYear() < 1 || utc.getUTCFullYear() > 9999) throw invalid();
    return utc.toISOString().slice(0, 19) + "." + fraction.slice(0, 6).padEnd(6, "0") + "Z";
  }

  function positive(value, name) {
    const number = Number(value);
    if (
      !/^\+?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(value) ||
      !Number.isFinite(number) ||
      number <= 0
    ) {
      throw new Error(name + " must be a positive finite number");
    }
    return number;
  }

  function cell(value) {
    if (typeof value === "number") return String(value);
    let text = String(value ?? "");
    // CSV quoting alone does not prevent spreadsheets from evaluating formulas.
    if (/^[\s\u0000-\u001f]*[=+\-@＝＋－＠]|^[\t\r\n]/.test(text)) text = "'" + text;
    return /[",\r\n]/.test(text) ? '"' + text.replaceAll('"', '""') + '"' : text;
  }

  function encode(rows) {
    return rows.map((row) => row.map(cell).join(",") + "\r\n").join("");
  }

  return { parse, timestamp, positive, encode };
})();

if (typeof module !== "undefined") module.exports = FluxCSV;
