"use strict";

// Reconcile the whole trace. Playback position only affects the Replay tab.
const audit = (() => {
  const outcomes = ["match", "changed", "missing", "extra"];
  const measures = ["open", "high", "low", "close", "volume", "trades", "vwap"];
  const columns = ["exchange", "product_id", "timestamp", ...measures];
  const minute = (row) => row.timestamp.slice(0, 16).replace("T", " ");
  const marketName = (row) => row.product_id + " · " + row.exchange;
  const number = (value) => (value == null ? "—" : String(Number(value.toPrecision(11))));
  const perPage = 8;
  let comparison, reference, referenceName, filter, visible, selected;
  let request = 0;

  function reset(candles = null, name = null) {
    request++;
    comparison = null;
    reference = candles;
    referenceName = name;
    $("auditError").textContent = "";
    $("actualGrace").value = grace;
    $("refGrace").value = grace === 10 ? 5 : Math.min(86400, Math.max(10, grace * 2));
    $("tolerance").value = "0";
    $("exact").checked = false;
    $("tolerance").disabled = false;
    $("auditSource").textContent = sourceName;
    $("auditSource").title = sourceName;
    $("saveAudit").disabled = $("saveRejected").disabled = $("saveAll").disabled = true;
    showReference();
  }

  function showReference() {
    $("fileTarget").hidden = $("detach").hidden = !reference;
    $("fileTarget").textContent = referenceName || "";
    $("fileTarget").title = referenceName || "";
    $("referenceWindow").hidden = Boolean(reference);
    $("attach").hidden = Boolean(reference);
  }

  function setting(id) {
    const input = $(id);
    if (!input.checkValidity() || input.value === "") {
      input.focus();
      throw new Error(
        id === "tolerance" ? "Use 0 to 10,000 basis points." : "Use a whole number from 0 to 86,400 seconds.",
      );
    }
    return input.valueAsNumber;
  }

  function calculate(candles, name) {
    const seconds = setting("actualGrace");
    const exact = $("exact").checked;
    const tolerance = exact ? 0 : setting("tolerance");
    const next = seconds === grace ? markets : FluxTape.replay(markets, seconds);
    const other = candles ? null : setting("refGrace");
    const target = candles || FluxCompare.candles(FluxTape.replay(next, other));
    const actual = FluxCompare.candles(next);
    const rows = FluxCompare.compare(actual, target, tolerance, { exact });
    const counts = { match: 0, changed: 0, missing: 0, extra: 0 };
    for (const row of rows) counts[row.status]++;
    const quality = summarizeTape(next);
    if (next !== markets) setTape(next, seconds, $("market").selectedIndex);
    return { rows, actual, counts, quality, tolerance, exact, other, referenceName: name };
  }

  function refresh(force = false, candles = reference, name = referenceName) {
    if (!force && comparison) return;
    // A later comparison supersedes a pending file read, even if validation fails.
    request++;
    try {
      // Commit the selected reference only after all settings and rows validate.
      comparison = calculate(candles, name);
      reference = candles;
      referenceName = name;
      showReference();
      $("auditError").textContent = "";
      renderSummary();
      chooseFilter(comparison.counts.match === comparison.rows.length ? "all" : "differences");
    } catch (error) {
      $("auditError").textContent = error.message + " The last completed comparison stays in view.";
    }
  }

  function renderSummary() {
    const { rows, counts, quality, other, tolerance, exact } = comparison;
    const differences = rows.length - counts.match;
    $("auditHeadline").textContent = !rows.length
      ? "No candles to compare"
      : !differences
        ? format(rows.length) + " of " + format(rows.length) + " candles match"
        : format(differences) + " of " + format(rows.length) + " candles differ";
    $("scope").textContent =
      "All markets · " +
      grace +
      "s vs " +
      (referenceName || other + "s") +
      " · " +
      (exact ? "Exact values" : tolerance + " bps + rounding allowance");
    $("qualityWarning").hidden = !(quality.invalid || quality.conflicts);
    $("qualityWarning").textContent = [
      quality.invalid ? "Invalid rows were excluded." : "",
      quality.conflicts ? "Some trade IDs have conflicting values. Flux kept the first arrival." : "",
      "Download rejected rows to review the source lines.",
    ]
      .filter(Boolean)
      .join(" ");
    $("saveAudit").disabled = false;
    $("saveAll").disabled = !comparison.actual.length;
    $("saveRejected").disabled = !quality.duplicate && !quality.late && !quality.invalid;

    const filters = $("statusFilter");
    filters.replaceChildren();
    for (const name of ["all", "differences", ...outcomes]) {
      const count = name === "all" ? rows.length : name === "differences" ? differences : counts[name];
      const button = label("button", "", name);
      button.dataset.filter = name;
      button.append(label("b", format(count)), name === "match" ? "matched" : name);
      button.onclick = () => chooseFilter(name);
      filters.append(button);
    }
    renderStrip(rows);
    const line = $("qualityLine");
    line.replaceChildren();
    for (const [name, value] of [
      ["Input rows", format(quality.rows)],
      ["Late", format(quality.late)],
      ["Duplicates", format(quality.duplicate)],
      ["ID conflicts", format(quality.conflicts)],
      ["Invalid", format(quality.invalid)],
      [
        "p99 arrival lag",
        quality.p99_ms == null
          ? "—"
          : quality.p99_ms >= 1000
            ? format(quality.p99_ms / 1000, 2) + " s"
            : format(quality.p99_ms, 1) + " ms",
      ],
    ]) {
      const metric = label("span", name + " ");
      metric.append(label("b", value));
      if ((name === "Invalid" || name === "ID conflicts") && value !== "0") metric.classList.add("attention");
      line.append(metric);
    }
    if (quality.grace100 != null) {
      const fit = label("button", "Include all unique trades · " + format(quality.grace100) + "s");
      fit.title = "Minimum grace needed on this tape. This changes which trades enter each candle.";
      fit.disabled = quality.grace100 > 86400 || quality.grace100 === grace;
      fit.onclick = () => {
        $("actualGrace").value = quality.grace100;
        refresh(true);
      };
      line.append(fit);
    }
  }

  // Each marker opens the first mismatch in its range. Group more minutes
  // on phones, keeping the selected minute highlighted across resizes.
  let stripWidth;
  const strip = $("minuteStrip");
  new ResizeObserver(() => {
    if (!comparison || !strip.clientWidth || strip.clientWidth === stripWidth) return;
    renderStrip(comparison.rows);
    highlight(visible[selected]);
  }).observe(strip);
  function renderStrip(rows) {
    stripWidth = strip.clientWidth;
    strip.replaceChildren();
    // Reserve a 24px target plus the 2px gap, including on wide touchscreens.
    const limit = Math.max(1, Math.min(120, Math.floor(stripWidth / 26)));
    const bucket = Math.max(1, Math.ceil(rows.length / limit));
    for (let i = 0; i < rows.length; i += bucket) {
      const range = rows.slice(i, i + bucket);
      const row = range.find((item) => item.status !== "match") || range[0];
      const button = label("button", "", row.status);
      button.dataset.from = i;
      button.dataset.to = i + range.length;
      button.title = minute(row) + " UTC · " + marketName(row) + " · " + row.status;
      button.setAttribute("aria-label", button.title);
      button.tabIndex = -1; // Every candle is also available in the paginated keyboard list.
      button.onclick = () => {
        chooseFilter("all", row);
        revealDetail();
      };
      strip.append(button);
    }
  }

  function chooseFilter(name, row) {
    filter = name;
    visible = comparison.rows.filter(
      (r) => name === "all" || (name === "differences" ? r.status !== "match" : r.status === name),
    );
    selected = row ? visible.indexOf(row) : 0;
    for (const button of $("statusFilter").children) {
      button.setAttribute("aria-pressed", button.dataset.filter === filter);
    }
    $("listTitle").textContent = name === "all" ? "All minutes" : name === "match" ? "Matched" : name;
    list();
  }

  function list() {
    const first = Math.floor(selected / perPage) * perPage;
    const end = Math.min(first + perPage, visible.length);
    $("previousPage").disabled = !first;
    $("nextPage").disabled = end === visible.length;
    $("pageCount").textContent = visible.length
      ? first + 1 + "–" + end + " of " + format(visible.length)
      : "0 rows";
    $("auditRows").replaceChildren();
    for (let i = first; i < end; i++) {
      const row = visible[i];
      const button = label("button", "", "minuteRow");
      const summary = label("span", "");
      summary.append(label("b", marketName(row)), label("small", minute(row) + " UTC"));
      button.append(summary, label("em", row.status, row.status));
      button.setAttribute("aria-pressed", selected === i);
      button.onclick = () => {
        selected = i;
        for (const prev of $("auditRows").children) prev.setAttribute("aria-pressed", prev === button);
        inspect(row);
        revealDetail();
      };
      $("auditRows").append(button);
    }
    revealRow();
    inspect(visible[selected]);
  }

  // Scroll the nested list only. Paging should not move the whole document.
  function revealRow() {
    const rows = $("auditRows");
    const active = rows.querySelector('[aria-pressed="true"]');
    if (!active || rows.scrollHeight <= rows.clientHeight) return;
    const bounds = rows.getBoundingClientRect();
    const row = active.getBoundingClientRect();
    if (row.top < bounds.top) rows.scrollTop += row.top - bounds.top;
    else if (row.bottom > bounds.bottom) rows.scrollTop += row.bottom - bounds.bottom;
  }
  new ResizeObserver(revealRow).observe($("auditRows"));

  function revealDetail() {
    if (matchMedia("(max-width: 900px)").matches) {
      $("inspector").focus({ preventScroll: true });
      $("inspector").scrollIntoView({ block: "nearest" });
    }
  }

  function highlight(row) {
    const position = comparison.rows.indexOf(row);
    for (const marker of $("minuteStrip").children) {
      marker.setAttribute(
        "aria-current",
        position >= Number(marker.dataset.from) && position < Number(marker.dataset.to),
      );
    }
  }

  function inspect(row) {
    highlight(row);
    const pane = $("inspector");
    pane.replaceChildren();
    if (!row) {
      pane.append(label("p", "No minutes in this filter. Choose All to inspect every candle."));
      return;
    }
    const heading = label("div", "", "detailTitle");
    heading.append(label("h2", marketName(row)), label("span", minute(row) + " UTC"));
    const outcome =
      row.status === "changed"
        ? row.fields.length + (row.fields.length === 1 ? " changed field" : " changed fields")
        : { match: "Matched", missing: "Missing from replay", extra: "Only in replay" }[row.status];
    heading.insertBefore(label("em", outcome, row.status), heading.lastChild);
    pane.append(heading);
    const table = document.createElement("table");
    const head = table.createTHead().insertRow();
    for (const text of ["Field", "Replay", "Reference", "Difference"]) {
      const th = label("th", text);
      th.scope = "col";
      if (text === "Difference") th.title = "Replay minus reference";
      head.append(th);
    }
    const body = table.createTBody();
    const withinTolerance = [];
    for (const field of measures) {
      const actual = row.actual?.[field],
        expected = row.reference?.[field];
      const tr = body.insertRow();
      if (row.fields.includes(field) || !row.actual || !row.reference) tr.className = "delta";
      const diff = actual == null || expected == null ? null : actual - expected;
      const change = diff === null ? "—" : (diff > 0 ? "+" : "") + Number(diff.toPrecision(7));
      if (diff && !row.fields.includes(field)) withinTolerance.push(field === "vwap" ? "VWAP" : field);
      // Never show the same rounded operands for a nonzero difference.
      const full = field === "trades" || (diff && number(actual) === number(expected));
      if (row.reference && expected == null) {
        tr.title = "The reference file omits this field.";
      }
      for (const value of [field === "vwap" ? "VWAP" : field, actual, expected, change]) {
        const cell = tr.insertCell();
        cell.textContent =
          typeof value === "string" || (full && value != null) ? String(value) : number(value);
        if (typeof value === "number") cell.title = String(value);
      }
      // On phones, keep the operands side by side and the delta underneath.
      if (diff) {
        const inline = label("span", "", "inline-change");
        const delta = label("span", "Δ ");
        delta.setAttribute("aria-hidden", "true");
        inline.append(label("span", "Difference ", "sr-only"), delta, change);
        tr.cells[2].append(inline);
      }
    }
    const scroll = label("div", "", "detailTable");
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", "Candle comparison by field");
    scroll.tabIndex = 0;
    scroll.append(table);
    pane.append(scroll);
    if (withinTolerance.length) {
      const names = withinTolerance.join(", ");
      pane.append(
        label(
          "p",
          "Within tolerance (" + names + "). Select Exact and compare again to flag these differences.",
        ),
      );
    }
    explain(row, pane);
  }

  function explain(row, pane) {
    const m = markets.findIndex((item) => item.exchange === row.exchange && item.product === row.product_id);
    const events = markets[m]?.events || [];
    const sameMinute = (e) => e.time.slice(0, 16) === row.timestamp.slice(0, 16);
    const trades = events.filter(sameMinute);
    const late = trades.filter((e) => e.status === "late");
    const repeats = trades.filter((e) => e.projection === "duplicate" || e.projection === "conflict");
    const focus = late[0] || repeats[0] || trades.at(-1);
    if (!focus) {
      pane.append(label("p", "No valid trade for this market and minute appears in the replay."));
      return;
    }
    const description = label(
      "p",
      format(trades.length) +
        (trades.length === 1 ? " valid arrival" : " valid arrivals") +
        " · " +
        late.length +
        " late · " +
        repeats.length +
        (repeats.length === 1 ? " repeated ID. " : " repeated IDs. "),
    );
    if (late.length)
      description.append("Line " + focus.row + " reached the replay after this minute closed.");
    if (focus.projection === "conflict") description.append(" A repeated ID carried a different payload.");
    const link = label("button", "Inspect line " + focus.row + " in Replay");
    const arrow = document.createElement("i");
    arrow.innerHTML = icon("arrow");
    link.append(arrow);
    link.onclick = () => inspectTrade(m, events.indexOf(focus));
    const trace = label("div", "", "traceAction");
    trace.append(description, link);
    pane.append(trace);
  }

  $("previousPage").onclick = () => {
    selected = Math.max(0, selected - perPage);
    list();
  };
  $("nextPage").onclick = () => {
    selected = (Math.floor(selected / perPage) + 1) * perPage;
    list();
  };
  for (const id of ["actualGrace", "refGrace", "tolerance"]) {
    $(id).onkeydown = (event) => {
      if (event.key === "Enter") refresh(true);
    };
  }
  $("exact").onchange = () => {
    $("tolerance").disabled = $("exact").checked;
  };
  $("applyAudit").onclick = () => refresh(true);
  $("checkDemo").onclick = openCheckExample;
  $("attach").onclick = () => $("attachFile").click();
  $("attachFile").onchange = async (event) => {
    const file = event.target.files[0];
    if (!file) return;
    const id = ++request;
    event.target.value = "";
    try {
      const parsed = FluxCompare.read(await readCSVFile(file));
      if (id !== request) return;
      refresh(true, parsed, file.name);
    } catch (error) {
      if (id === request) $("auditError").textContent = error.message;
    }
  };
  $("detach").onclick = () => {
    // A previously invalid, now hidden grace input must not trap the user.
    const input = $("refGrace");
    if (!input.value || !input.checkValidity()) input.value = grace === 10 ? 5 : 10;
    refresh(true, null, null);
  };
  $("saveAll").onclick = () =>
    save(
      "flux-markets.csv",
      FluxCSV.encode([columns, ...comparison.actual.map((c) => columns.map((key) => c[key]))]),
    );
  $("saveAudit").onclick = () => {
    const { rows, counts, quality, tolerance, other } = comparison;
    const report = {
      source: sourceName,
      grace_seconds: grace,
      reference: comparison.referenceName || { grace_seconds: other },
      tolerance_bps: tolerance,
      exact: comparison.exact,
      counts,
      quality,
      differences: rows.filter((r) => r.status !== "match"),
    };
    save("flux-comparison.json", JSON.stringify(report, null, 2), "application/json");
  };
  $("saveRejected").onclick = () => {
    const rejected = markets.flatMap((item) =>
      item.events
        .filter((e) => e.status !== "accepted")
        .map((e) => [e.row, item.exchange, item.product, e.id, e.status, e.projection, e.detail]),
    );
    rejected.sort((a, b) => a[0] - b[0]);
    save(
      "flux-rejected.csv",
      FluxCSV.encode([
        ["row", "exchange", "product_id", "trade_id", "status", "projection", "detail"],
        ...rejected,
      ]),
    );
  };

  return { reset, refresh };
})();
