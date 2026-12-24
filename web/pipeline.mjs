import { telemetryCSV } from "./pipeline-export.mjs";
import { sample, history as recordedHistory } from "./pipeline-example.mjs";
import { drawOutputs } from "./pipeline-outputs.mjs";
import { createSeries, drawSeries } from "./pipeline-series.mjs";
import { watchRun } from "./pipeline-stream.mjs";

const id = (name) => document.getElementById(name);
const integer = new Intl.NumberFormat("en-US");
const decimals = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const count = (n) => (Number.isFinite(n) ? integer.format(n) : "—");
const amount = (n, formatter = decimals) => (Number.isFinite(n) ? formatter.format(n) : "—");
const utc = (ms) => new Date(ms).toISOString().slice(11, 19) + " UTC";
const nodes = new Map([...document.querySelectorAll("[data-node]")].map((el) => [el.dataset.node, el]));
const groups = new Map([...document.querySelectorAll("[data-group]")].map((el) => [el.dataset.group, el]));
const errors = {
  busy: "A run is starting or finishing. Try joining again in a few seconds.",
  limit: "Live runs have reached their usage limit. View the recorded run or try again later.",
  stale: "The sampler stopped responding. The last measurements are frozen.",
  unavailable: "Couldn’t reach the live pipeline. Try again or view the recorded run.",
};

const descriptions = {
  kafka: "Three independent consumer groups read the same trade batches from one broker.",
  candles: "Groups trades by market and minute. Offsets wait for the PostgreSQL write.",
  quotes: "Keeps the last trade for each market in Redis and skips duplicate deliveries.",
  indicators: "Updates rolling indicators for each market and saves them to Redis.",
  postgres: "Stores closed one-minute candles, including volume and VWAP.",
  redis: "Serves the latest price and indicator values for markets with trades.",
  api: "FastAPI checks both stores before reporting that the service is ready.",
};
let selectedNode;
function inspect(key) {
  const current = nodes.get(key);
  selectedNode?.setAttribute("aria-pressed", "false");
  selectedNode = current;
  current.setAttribute("aria-pressed", "true");
  id("nodeName").textContent = current.querySelector("b").textContent;
  id("nodeDescription").textContent =
    descriptions[key] ?? "Normalizes spot trades from the exchange WebSocket for Kafka.";
  id("nodeData").textContent = current.title;
}
const buttons = [...nodes.values()];
buttons.forEach((button, i) => {
  button.addEventListener("click", () => inspect(button.dataset.node));
  button.addEventListener("keydown", (event) => {
    const step = { ArrowLeft: -1, ArrowUp: -1, ArrowRight: 1, ArrowDown: 1 }[event.key];
    if (!step) return;
    event.preventDefault();
    buttons[(i + step + buttons.length) % buttons.length].focus();
  });
});
inspect("kafka");

function node(key, active, value, detail = "") {
  const el = nodes.get(key);
  if (!el) return;
  el.dataset.active = String(active && !!controller);
  el.querySelector("[data-value]").textContent = value;
  el.title = detail;
  if (selectedNode === el) id("nodeData").textContent = detail;
}

function drawWorkers(workers) {
  for (const worker of workers) {
    const row = groups.get(worker.role);
    if (!row) continue;
    const { role, up, trades, writes, duplicates, dlq, p95Ms, lag, consumed, pinned, late, conflicts } =
      worker;
    const fields = {
      state: up ? (consumed ? "Running" : "Ready") : "Waiting",
      batches: count(consumed),
      held: count(pinned),
      handled: count(trades),
      writes: count(writes),
      duplicates: count(duplicates),
      dlq: count(dlq),
      p95: amount(p95Ms),
      lag: count(lag),
    };
    const details = up
      ? [
          count(consumed) + " batches read",
          count(pinned) + " offsets held",
          role === "candles" ? count(late) + " late trades" : count(conflicts) + " conflicts",
        ].join(" · ")
      : "Waiting for worker metrics";
    node(role, up, up ? count(trades) + " trades" : "Waiting", details);
    row.title = details;
    for (const cell of row.querySelectorAll("[data-field]")) {
      cell.textContent = up || cell.dataset.field === "state" ? fields[cell.dataset.field] : "—";
    }
  }
}

const samples = [];
const download = id("metricsCSV");
download.addEventListener("click", () => {
  if (!samples.length) return;
  const csv = new Blob([telemetryCSV(samples)], { type: "text/csv;charset=utf-8" });
  const link = document.createElement("a");
  const source = document.body.dataset.state === "recorded" ? "recorded" : "live";
  link.download = "flux-kafka-" + source + "-" + samples[0].sampledAt + ".csv";
  link.href = URL.createObjectURL(csv);
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 3000);
});

function draw(data, series) {
  const { feeds, workers, ingestionUp, api, sampledAt, markets, candle } = data;
  samples.push({ sampledAt, ingestionUp, feeds, workers });
  download.disabled = false;
  // Nothing runs behind the recording, so nothing in it is "Ready".
  const ready = controller ? "Ready" : "Recorded";
  let published = 0;
  for (const feed of feeds) {
    published += feed.published;
    const status = feed.connected ? count(feed.published) + " batches" : ingestionUp ? "Offline" : "Waiting";
    const last = feed.ackAt ? "Last Kafka ack at " + utc(feed.ackAt) : "Awaiting first Kafka ack";
    node(
      feed.venue,
      feed.connected,
      status,
      last + " · " + count(feed.reconnects) + " reconnects · " + count(feed.rejected) + " rejected",
    );
  }
  const recent = feeds.some((feed) => feed.ackAt && sampledAt - feed.ackAt < 15000);
  node(
    "kafka",
    recent,
    published ? count(published) + " acked" : "Waiting",
    "market_trades · " + count(published) + " batches acknowledged",
  );
  node(
    "postgres",
    api.postgres,
    api.postgres ? ready : "Waiting",
    api.postgres
      ? count(workers.find((w) => w.role === "candles")?.writes) + " candle writes"
      : "Waiting for schema check",
  );
  node(
    "redis",
    api.redis,
    api.redis ? ready : "Waiting",
    api.redis ? count(markets.length) + " markets with prices" : "Waiting for connection",
  );
  node(
    "api",
    api.up && api.postgres && api.redis,
    api.up ? (api.postgres && api.redis ? ready : "Starting") : "Waiting",
    "FastAPI /ready",
  );
  drawWorkers(workers);
  drawOutputs(markets, candle);
  const { rate, lag, rates, lags, times } = series.add(data);
  id("rateValue").textContent = amount(rate);
  id("lagValue").textContent = count(lag);
  id("lagUnit").textContent = lag === 1 ? "record" : "records";
  drawSeries(id("rateChart"), rates, times);
  drawSeries(id("lagChart"), lags, times);
  id("updated").textContent = "Updated " + utc(sampledAt);
  return recent;
}

function setState(state, label, note) {
  document.body.dataset.state = state;
  id("state").textContent = label;
  id("runNote").textContent = note;
}

function clear() {
  samples.length = 0;
  download.disabled = true;
  for (const key of nodes.keys()) node(key, false, "—");
  for (const el of document.querySelectorAll("[data-field],#rateValue,#lagValue")) el.textContent = "—";
  for (const chart of ["rateChart", "lagChart"]) drawSeries(id(chart), [], []);
  id("lagUnit").textContent = "records";
  id("updated").textContent = "Waiting for a sample";
  id("timer").textContent = "03:00";
  id("assetFilter").value = "";
  drawOutputs([], null);
}

function countdown(end) {
  const seconds = Math.max(0, Math.ceil((end - performance.now()) / 1000));
  id("timer").textContent = [Math.floor(seconds / 60), seconds % 60]
    .map((v) => String(v).padStart(2, "0"))
    .join(":");
}

// Loading the page never starts compute. Only a user click can open a session.
const example = id("example");
const button = id("start");
let controller;
function showExample() {
  if (controller) return;
  clear();
  const series = createSeries();
  for (const [sampledAt, published, lag, trades] of recordedHistory) {
    const feeds = sample.feeds.map(({ venue }, i) => ({ venue, published: published[i] }));
    const workers = sample.workers.map(({ role }, i) => ({ role, lag: lag[i], trades: trades[i], up: true }));
    const frame = { sampledAt, ingestionUp: true, feeds, workers };
    samples.push(frame);
    series.add(frame);
  }
  draw(sample, series);
  for (const cell of document.querySelectorAll('[data-field="state"]')) cell.textContent = "Recorded";
  id("timer").hidden = true;
  const date = new Date(sample.sampledAt).toLocaleDateString("en-GB", {
    day: "numeric",
    month: "short",
    year: "numeric",
    timeZone: "UTC",
  });
  setState("recorded", "Recorded", date + " · Last sample " + utc(sample.sampledAt) + " · A live run lasts 3 min");
  button.textContent = "Start live run";
  example.hidden = true;
}
example.addEventListener("click", () => {
  showExample();
  button.focus({ preventScroll: true });
});

async function start() {
  if (controller) {
    controller.abort();
    return;
  }
  controller = new AbortController();
  example.hidden = true;
  const series = createSeries();
  let timer,
    shared = false,
    joined = false,
    seen = false,
    ended = false;
  clear();
  id("timer").hidden = false;
  setState("starting", "Starting", "Connecting to the shared session…");
  button.textContent = "Leave run";
  try {
    const result = await watchRun((message) => {
      if (message.type === "session") {
        joined = true;
        shared = message.shared;
        const deadline = performance.now() + message.remaining;
        countdown(deadline);
        timer = setInterval(() => countdown(deadline), 500);
        setState(
          "starting",
          "Starting",
          shared ? "Joining the active run…" : "Starting Apache Kafka and the databases…",
        );
      }
      if (message.type === "sample") {
        const receiving = draw(message.data, series);
        seen ||= receiving;
        if (receiving)
          setState(
            "running",
            "Live",
            shared
              ? "You joined a shared run. Leaving won’t stop it for other viewers."
              : "Sampling every two seconds. The run stops automatically.",
          );
        else if (seen)
          setState("starting", "Waiting", "No recent Kafka acknowledgement. Watching for new trades…");
        else if (message.data.ingestionUp)
          setState("starting", "Connecting", "Waiting for the first exchange trades…");
      }
    }, controller);
    if (result.type === "error") setState("error", "Unavailable", errors[result.code] || errors.unavailable);
    else {
      ended = true;
      setState("idle", "Finished", "Session ended. The last measurements are frozen.");
    }
  } catch (error) {
    if (error.name === "AbortError")
      setState("idle", "Left run", joined ? "The shared run will end on its original timer." : "You left before a run began.");
    else if (!joined) setState("error", "Unavailable", errors.unavailable);
    else setState("error", "Disconnected", "Telemetry stopped. Reconnect to check for an active session.");
  } finally {
    clearInterval(timer);
    for (const el of nodes.values()) el.dataset.active = "false";
    for (const cell of document.querySelectorAll('[data-field="state"]')) cell.textContent = "—";
    // Nothing checks the stores once the stream has stopped.
    for (const key of ["postgres", "redis", "api"]) nodes.get(key).querySelector("[data-value]").textContent = "—";
    if (!samples.length) id("updated").textContent = "No samples";
    id("timer").hidden = !ended;
    id("timer").textContent = ended ? "00:00" : "—";
    button.textContent = ended ? "Start new run" : "Start or join run";
    example.hidden = false;
    controller = null;
  }
}
button.addEventListener("click", start);
// The markup can paint before the module graph arrives on a cold visit.
button.disabled = false;
showExample();
window.addEventListener("pagehide", () => controller?.abort());
