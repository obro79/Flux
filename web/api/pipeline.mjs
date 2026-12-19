// The only input is a request to watch the fixed, read-only public demo.
// No browser-supplied URL, shell fragment, VM name, credentials or market data.
const SNAPSHOT = "snap_de837133d9c9d9d2caec88b6cab5";
const RUN_MS = 180_000;
const MAX_STARTS = 16;
const CPU_BUDGET_MS = 450_000;
const EXCHANGES = [
  "advanced-trade-ws.coinbase.com",
  "ws.kraken.com",
  "ws.bitstamp.net",
  "api-pub.bitfinex.com",
];
const pause = (ms) => new Promise((done) => setTimeout(done, ms));
const prefix = (time) => "flux-kafka-" + new Date(time).toISOString().slice(0, 10) + "-";

async function runs(Sandbox, time) {
  const namePrefix = prefix(time);
  const list = await Sandbox.list({ namePrefix, sortBy: "name", limit: MAX_STARTS + 1 });
  return list.sandboxes.filter((s) => s.name.startsWith(namePrefix));
}

async function join(Sandbox, name) {
  const vm = await Sandbox.get({ name, resume: false });
  if (vm.persistent || vm.sourceSnapshotId !== SNAPSHOT || vm.status !== "running") {
    return { error: "busy" };
  }
  return { vm, shared: true };
}

export async function openRun(Sandbox, now = Date.now()) {
  const today = await runs(Sandbox, now);
  // A visitor arriving just after midnight UTC can still see yesterday's run.
  const overlapping = prefix(now) !== prefix(now - RUN_MS) ? await runs(Sandbox, now - RUN_MS) : [];
  const active = [...today, ...overlapping].find((s) => ["running", "pending"].includes(s.status));
  if (active?.persistent) return { error: "busy" };
  if (active) return join(Sandbox, active.name);

  const used = today.reduce((sum, s) => sum + (s.totalActiveCpuDurationMs ?? RUN_MS * 2), 0);
  if (today.length >= MAX_STARTS || used >= CPU_BUDGET_MS) return { error: "limit" };

  // Allocation is atomic at Vercel. Two concurrent cold invocations request
  // the same name, and only the winner is allowed to start the supervisor.
  const name = prefix(now) + String(today.length + 1).padStart(2, "0");
  let vm;
  try {
    vm = await Sandbox.create({
      name,
      persistent: false,
      timeout: RUN_MS,
      resources: { vcpus: 2 },
      networkPolicy: { allow: EXCHANGES },
      source: { type: "snapshot", snapshotId: SNAPSHOT },
    });
  } catch (error) {
    if ([409, 422].includes(error.response?.status)) return join(Sandbox, name);
    throw error;
  }
  try {
    await vm.runCommand({
      cmd: "/vercel/.venv/bin/python",
      args: ["-m", "services.observatory.launch"],
      cwd: "/vercel",
      detached: true,
    });
  } catch (error) {
    await vm.stop().catch(() => {});
    throw error;
  }
  return { vm, shared: false };
}

export function allowed(req) {
  const { origin, host } = req.headers;
  if (!host || !/^[a-zA-Z0-9.-]+(:[0-9]+)?$/.test(host)) return false;
  if (req.body != null && req.body !== "" && !(Buffer.isBuffer(req.body) && !req.body.length)) return false;
  const local = /^127\.0\.0\.1:\d+$/.test(host);
  return (
    origin === (local ? "http://" : "https://") + host &&
    req.headers["x-flux-run"] === "watch" &&
    !req.headers["transfer-encoding"] &&
    (req.headers["content-length"] ?? "0") === "0" &&
    !req.url.includes("?") &&
    (req.headers["sec-fetch-site"] ?? "same-origin") === "same-origin"
  );
}

async function observe(vm, shared, send, closed) {
  const deadline = Math.min(vm.expiresAt?.getTime() ?? Infinity, vm.createdAt.getTime() + RUN_MS);
  send({ type: "session", shared, remaining: Math.max(0, deadline - Date.now()) });
  let last = 0;
  let received = Date.now();
  while (!closed() && Date.now() < deadline - 500) {
    const start = Date.now();
    // Never surface command output or service logs. Only the sampler writes this
    // atomically replaced file, using explicit fields and fixed exchange names.
    const bytes = await vm
      .readFileToBuffer(
        {
          path: "/vercel/flux-status.json",
        },
        { signal: AbortSignal.timeout(5000) },
      )
      .catch(() => null);
    if (bytes?.length && bytes.length <= 24000) {
      const data = JSON.parse(bytes.toString());
      if (data.sampledAt > last && Math.abs(Date.now() - data.sampledAt) < 10_000) {
        last = data.sampledAt;
        received = Date.now();
        send({ type: "sample", data });
      }
    }
    if (Date.now() - received > (last ? 12_000 : 25_000)) return send({ type: "error", code: "stale" });
    await pause(Math.max(0, Math.min(deadline, start + 2000) - Date.now()));
  }
  if (!closed()) send({ type: "end" });
}

export default async function handler(req, res) {
  res.setHeader("Cache-Control", "private, no-store, no-transform");
  res.setHeader("Content-Type", "application/x-ndjson; charset=utf-8");
  res.setHeader("X-Content-Type-Options", "nosniff");
  if (req.method !== "POST" || !allowed(req)) {
    res.setHeader("Allow", "POST");
    res.statusCode = req.method !== "POST" ? 405 : 403;
    return res.end();
  }
  let closed = false;
  res.on("close", () => {
    closed = true;
  });
  const send = (message) => {
    if (!closed) res.write(JSON.stringify(message) + "\n");
  };
  try {
    send({ type: "connecting" });
    const { Sandbox } = await import("@vercel/sandbox");
    const session = await openRun(Sandbox);
    if (session.error) send({ type: "error", code: session.error });
    else await observe(session.vm, session.shared, send, () => closed);
  } catch (error) {
    // Retain a small diagnostic in project logs without credentials or provider bodies.
    const status = error.response?.status;
    console.error("Flux pipeline unavailable", status ?? error.name, error.json?.error?.code);
    send({ type: "error", code: status === 429 ? "limit" : "unavailable" });
  } finally {
    if (!closed) res.end();
  }
}
