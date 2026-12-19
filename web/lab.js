"use strict";

// This script runs only in the hosted build, after the standalone report has initialized.
(() => {
  const nav = document.querySelector("header nav");
  const brand = document.createElement("a");
  brand.href = "/";
  brand.className = "brand";
  brand.setAttribute("aria-label", "Flux home");
  // The report's content policy allows embedded images only.
  brand.innerHTML =
    '<svg viewBox="0 0 36 32" fill="#578bff" aria-hidden="true">' +
    '<path d="M9 3h26l-5.5 6.5H6.5zM5.5 13h21L21 19.5H3zM2.5 23H14l-5.5 6.5H0z"/></svg><span>Flux</span>';
  const rail = label("div", "", "lab-rail");
  const heading = label("strong", "", "lab-title");
  document.querySelector("header .brand").replaceWith(rail, heading);
  rail.append(brand, nav);

  const home = document.createElement("a");
  home.href = "/";
  home.title = "Markets";
  home.innerHTML = "<i>" + icon("bars") + "</i><span>Markets</span>";
  home.querySelector("path").setAttribute("d", "M7 3v4m0 9v5M4 7h6v9H4zM17 2v8m0 8v4m-3-12h6v8h-6z");
  nav.prepend(home);
  const reportLinks = document.createElement("div");
  reportLinks.className = "report-links";
  reportLinks.setAttribute("role", "navigation");
  reportLinks.setAttribute("aria-label", "Benchmark reports");
  reportLinks.innerHTML =
    '<a href="/policy.html">Routing</a><a href="/study.html">BTC execution</a>' +
    '<a href="/lab.html#results" aria-current="page">System tests</a>';
  $("results").prepend(reportLinks);
  $("saveResults").lastChild.textContent = "System tests (JSON)";
  $("saveResults").setAttribute("aria-label", "Download system tests as JSON");
  const routes = new Set(pages.map((button) => button.dataset.page));
  // Keep the navigation marks consistent with Markets without loading another script.
  const marks = {
    replay: "M3 5v5h5M3 10a9 9 0 1 1 .6 6M10 8l6 4-6 4z",
    audit: "M8 4H3v16h5m8-16h5v16h-5M12 2v20",
    pipeline: "M3 3h6v6H3zM15 15h6v6h-6zM6 9v6a3 3 0 0 0 3 3h6M9 6h6a3 3 0 0 1 3 3v6",
    results: "M3 18a10 10 0 1 1 18 0H3zM12 14l5-6m-9 3 1 1",
  };

  // Allow the two grace fields and the recovery steps to stack their labels on phones.
  for (const field of document.querySelectorAll(".audit-controls .inputs:first-child label")) {
    field.firstChild.replaceWith(label("span", field.firstChild.textContent));
  }
  for (const step of $("stages").children) {
    step.textContent = step.textContent.replace(". ", ".\n");
  }

  const context = label("div", "");
  context.id = "captureContext";
  const title = label("strong", "");
  const scope = label("span", "");
  const notice = label("span", "");
  notice.id = "captureNotice";
  notice.setAttribute("role", "status");
  context.append(title, scope, notice);
  $("replay").prepend(context);
  context.hidden = true;

  const tickButton = label("button", "Ticks");
  tickButton.id = "tickInterval";
  tickButton.title = "Accepted trades in arrival order";
  tickButton.hidden = true;
  // Keep the existing indices for the four minute-based buttons.
  $("intervals").append(tickButton);
  const candleKeys = $("chartKeys").textContent;
  let captureSource,
    useTicks = false;

  function chooseTicks(enabled) {
    useTicks = enabled;
    $("replay").classList.toggle("tick-view", enabled);
    $("chartKeys").textContent = enabled
      ? "Left and right inspect trades. Enter selects a trade. Escape clears the crosshair."
      : candleKeys;
    tickButton.setAttribute("aria-pressed", enabled);
    for (const button of $("intervals").querySelectorAll("[data-minutes]")) {
      button.setAttribute("aria-pressed", !enabled && Number(button.dataset.minutes) === interval);
    }
  }

  tickButton.onclick = (event) => {
    event.stopPropagation();
    chooseTicks(true);
    draw();
  };
  $("intervals").addEventListener(
    "click",
    (event) => {
      if (event.target.closest("[data-minutes]") && useTicks) chooseTicks(false);
    },
    true,
  );

  // Reuse the chart's keyboard, hover and seek handling. The original event
  // index is retained even when rejected rows sit between accepted trades.
  function captureView(rows, position) {
    if (sourceName !== captureSource) return null;
    const venue = market.exchange[0].toUpperCase() + market.exchange.slice(1);
    scope.textContent = "Counts for " + venue + " only";
    $("foot").textContent =
      "Live capture · " +
      grace +
      "s grace · " +
      (useTicks ? "Accepted trades in arrival order" : "Event-time candles");
    if (!useTicks) return null;
    const points = [];
    for (let i = position; i >= 0 && points.length < 180; i--) {
      const row = rows[i];
      if (row.status !== "accepted") continue;
      points.push({
        i,
        id: row.id,
        timestamp: row.arrival,
        side: row.side,
        high: row.price,
        low: row.price,
        close: row.price,
        volume: row.size,
      });
    }
    return points.reverse();
  }

  function clearCapture() {
    captureSource = null;
    tickView = null;
    tickButton.hidden = true;
    chooseTicks(false);
    $("replay").classList.remove("has-capture");
    title.textContent = scope.textContent = notice.textContent = "";
    context.hidden = true;
  }

  function captureError(text) {
    context.hidden = false;
    notice.classList.add("error");
    notice.textContent = text;
  }

  function loadCapture() {
    let payload;
    try {
      payload = JSON.parse(sessionStorage.getItem("flux.replay.v1"));
    } catch {
      captureError("This tab cannot read the capture. Open the downloaded CSV or try again from Markets.");
      return;
    }
    if (!payload || typeof payload.csv !== "string" || !payload.csv.trim()) {
      captureError("No capture in this tab. Open Markets and select Replay trades, or use your CSV.");
      return;
    }
    try {
      const label =
        typeof payload.label === "string" && payload.label.trim() ? payload.label : "Live capture";
      openTrades(payload.csv, null, label, null);
      captureSource = label;
      title.textContent = label;
      context.hidden = false;
      notice.classList.remove("error");
      const n = payload.adjusted;
      notice.textContent =
        Number.isSafeInteger(n) && n > 0
          ? format(n) + (n === 1 ? " receipt time adjusted" : " receipt times adjusted")
          : "";
      notice.title =
        "When the browser clock lagged the exchange, replay used the exchange timestamp for receipt.";
      $("replay").classList.add("has-capture");
      tickButton.hidden = false;
      tickView = captureView;
      chooseTicks(true);
      const busiest = markets.reduce(
        (best, item, i) => (item.events.length > markets[best].events.length ? i : best),
        0,
      );
      $("market").selectedIndex = busiest;
      loadMarket(busiest);
    } catch (error) {
      captureError("Could not open this capture. " + error.message);
    }
  }

  // showPage also clicks these buttons after an import or a jump from Compare.
  // pushState avoids the default hash scroll that would hide the navigation.
  let routing = false;
  for (const button of pages) {
    const name = button.dataset.page;
    button.querySelector("path").setAttribute("d", marks[name]);
    if (name === "pipeline" || name === "results") {
      // Hash routing activates the old report panel. A visitor following
      // either native link should navigate to the relevant workspace.
      button.addEventListener(
        "click",
        (event) => {
          if (routing) event.preventDefault();
          else event.stopImmediatePropagation();
        },
        true,
      );
    }
    button.addEventListener("click", () => {
      heading.textContent = name === "pipeline" ? "Recorded crash test" : button.textContent.trim();
      document.title = "Flux · " + heading.textContent;
      if (captureSource && sourceName !== captureSource) clearCapture();
      if (!captureSource && !routing) context.hidden = true;
      if (!routing && location.hash !== "#" + name) history.pushState(null, "", "#" + name);
    });
  }

  function route() {
    const name = location.hash.slice(1);
    routing = true;
    try {
      if ($("deadlineDialog").open) $("deadlineDialog").close();
      showPage(name === "reuse" ? "results" : routes.has(name) ? name : "replay");
      if (name === "reuse") {
        $("quoteSample").open = true;
        $("quoteSample").scrollIntoView({ block: "start" });
      }
      if (name === "capture") loadCapture();
      // Only replace the initial synthetic report. A hash change must never
      // silently replace the visitor's uploaded CSV or live capture.
      if (name === "deadline" && (sample || (exampleLoaded && grace === 5))) {
        if (sample) openCheckExample();
        const m = markets.findIndex((item) => item.product === "BTC-USD");
        const i = markets[m]?.events.findIndex((event) => event.status === "late");
        if (i >= 0) {
          inspectTrade(m, i);
          $("inspectDeadline").click();
        }
      }
    } finally {
      routing = false;
    }
  }

  window.addEventListener("hashchange", route);
  // The browser scrolls to the initial fragment after the load event.
  window.addEventListener("load", () => requestAnimationFrame(() => {
    if (location.hash === "#reuse") $("quoteSample").scrollIntoView({ block: "start" });
    else window.scrollTo(0, 0);
  }), { once: true });
  route();
  document.fonts.ready.then(() => {
    if (!$("replay").hidden) draw();
  });
})();
