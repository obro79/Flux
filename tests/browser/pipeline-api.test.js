"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");

let handler, allowed, openRun;
test.before(async () => {
  ({ default: handler, allowed, openRun } = await import("../../web/api/pipeline.mjs"));
});

const request = (headers = {}, overrides = {}) => ({
  method: "POST",
  url: "/api/pipeline",
  headers: { host: "flux.example", origin: "https://flux.example", "x-flux-run": "watch", ...headers },
  ...overrides,
});

test("accepts empty same-origin watch requests and the loopback development origin", () => {
  assert.ok(allowed(request()));
  assert.ok(allowed(request({}, { body: Buffer.alloc(0) })));
  assert.ok(allowed(request({ "content-length": "0", "sec-fetch-site": "same-origin" }, { body: "" })));
  assert.ok(allowed(request({ host: "127.0.0.1:3000", origin: "http://127.0.0.1:3000" })));
});

async function rejectsRequest(req, status) {
  const headers = {};
  let ends = 0;
  const response = {
    setHeader(name, value) {
      headers[name] = value;
    },
    end() {
      ends++;
    },
    // Prevent even an accidentally accepted request from reaching the provider import.
    on() {
      assert.fail("unexpected session start");
    },
  };
  await handler(req, response);
  assert.equal(response.statusCode, status);
  assert.equal(headers.Allow, "POST");
  assert.match(headers["Cache-Control"], /no-store/);
  assert.equal(ends, 1);
}

test("non-POST requests never start a session", async () => {
  for (const method of ["GET", "HEAD", "OPTIONS", "PUT"]) {
    await rejectsRequest(request({}, { method }), 405);
  }
});

test("rejects malformed, cross-origin and nonempty requests before importing the SDK", async () => {
  for (const req of [
    request({ origin: undefined }),
    request({ origin: "https://other.example" }),
    request({ origin: "http://flux.example" }),
    request({ host: undefined, origin: "https://undefined" }),
    request({ host: "flux.example/path", origin: "https://flux.example/path" }),
    request({ "sec-fetch-site": "cross-site" }),
    request({ "x-flux-run": undefined }),
    request({ "x-flux-run": "start" }),
    request({ "transfer-encoding": "chunked" }),
    request({ "content-length": "12" }),
    request({ "content-length": "unknown" }),
    request({}, { url: "/api/pipeline?name=other" }),
    request({}, { body: "data" }),
    request({}, { body: {} }),
    request({}, { body: Buffer.from("data") }),
  ]) {
    assert.equal(allowed(req), false);
    await rejectsRequest(req, 403);
  }
});

const now = Date.parse("2026-12-18T12:00:00Z");
const prefix = "flux-kafka-2026-12-18-";
const snapshotId = "snap_de837133d9c9d9d2caec88b6cab5";
const stopped = (index, cpu = 1) => ({
  name: prefix + String(index).padStart(2, "0"),
  status: "stopped",
  totalActiveCpuDurationMs: cpu,
});

function sandbox(listed = []) {
  const calls = { list: [], get: [], create: [], commands: [], stops: 0 };
  const vm = {
    persistent: false,
    sourceSnapshotId: snapshotId,
    status: "running",
    async runCommand(command) {
      calls.commands.push(command);
    },
    async stop() {
      calls.stops++;
    },
  };
  const Sandbox = {
    async list(options) {
      calls.list.push(options);
      return { sandboxes: listed.filter((item) => item.name.startsWith(options.namePrefix)) };
    },
    async get(options) {
      calls.get.push(options);
      return vm;
    },
    async create(options) {
      calls.create.push(options);
      return vm;
    },
  };
  return { Sandbox, calls, vm };
}

test("cold start restricts resources, network, snapshot and detached command", async () => {
  const { Sandbox, calls, vm } = sandbox([stopped(1)]);
  assert.deepEqual(await openRun(Sandbox, now), { vm, shared: false });
  assert.deepEqual(calls.create, [
    {
      name: prefix + "02",
      persistent: false,
      timeout: 180_000,
      resources: { vcpus: 2 },
      source: { type: "snapshot", snapshotId },
      networkPolicy: {
        allow: ["advanced-trade-ws.coinbase.com", "ws.kraken.com", "ws.bitstamp.net", "api-pub.bitfinex.com"],
      },
    },
  ]);
  assert.deepEqual(calls.commands, [
    {
      cmd: "/vercel/.venv/bin/python",
      args: ["-m", "services.observatory.launch"],
      cwd: "/vercel",
      detached: true,
    },
  ]);
  assert.equal(calls.stops, 0);
});

test("joins a running demo without a resume or a second command, even at the CPU limit", async () => {
  const name = prefix + "02";
  const { Sandbox, vm, calls } = sandbox([stopped(1, 450_000), { name, status: "running" }]);
  assert.deepEqual(await openRun(Sandbox, now), { vm, shared: true });
  assert.deepEqual(calls.get, [{ name, resume: false }]);
  assert.deepEqual(calls.create, []);
  assert.deepEqual(calls.commands, []);
});

test("never resumes or launches a persistent, wrong-snapshot or no-longer-running candidate", async () => {
  const active = { name: prefix + "01", status: "running" };
  const pending = sandbox([{ ...active, status: "pending" }]);
  pending.vm.status = "pending";
  assert.deepEqual(await openRun(pending.Sandbox, now), { error: "busy" });
  assert.deepEqual(pending.calls.create, []);
  assert.deepEqual(pending.calls.commands, []);
  const persistent = sandbox([{ ...active, persistent: true }]);
  assert.deepEqual(await openRun(persistent.Sandbox, now), { error: "busy" });
  assert.deepEqual(persistent.calls.get, []);
  assert.deepEqual(persistent.calls.create, []);
  for (const invalid of [
    { persistent: true },
    { sourceSnapshotId: "other" },
    { status: "stopped" },
    { status: "pending" },
  ]) {
    const { Sandbox, vm, calls } = sandbox([active]);
    Object.assign(vm, invalid);
    assert.deepEqual(await openRun(Sandbox, now), { error: "busy" });
    assert.deepEqual(calls.get, [{ name: active.name, resume: false }]);
    assert.deepEqual(calls.create, []);
    assert.deepEqual(calls.commands, []);
    assert.equal(calls.stops, 0);
  }
});

test("blocks new starts at either daily threshold, charging unknown CPU usage conservatively", async () => {
  for (const listed of [
    Array.from({ length: 16 }, (_, i) => stopped(i + 1)),
    [stopped(1, 200_000), stopped(2, 250_000)],
    [stopped(1, null), stopped(2, 90_000)],
  ]) {
    const { Sandbox, calls } = sandbox(listed);
    assert.deepEqual(await openRun(Sandbox, now), { error: "limit" });
    assert.deepEqual(calls.create, []);
    assert.deepEqual(calls.get, []);
  }
});

test("concurrent cold starts claim one name and launch one supervisor", async () => {
  for (const status of [409, 422]) {
    const { Sandbox, calls, vm } = sandbox();
    Sandbox.create = async ({ name }) => {
      calls.create.push(name);
      if (calls.create.length > 1) throw Object.assign(new Error("name taken"), { response: { status } });
      return vm;
    };
    const runs = await Promise.all([openRun(Sandbox, now), openRun(Sandbox, now)]);
    assert.deepEqual(runs.map((run) => run.shared).sort(), [false, true]);
    assert.deepEqual(calls.create, [prefix + "01", prefix + "01"]);
    assert.deepEqual(calls.get, [{ name: prefix + "01", resume: false }]);
    assert.equal(calls.commands.length, 1);
  }
});

test("creation errors other than name collisions propagate without joining", async () => {
  const { Sandbox, calls } = sandbox();
  const error = Object.assign(new Error("provider limit"), { response: { status: 429 } });
  Sandbox.create = async () => {
    throw error;
  };
  await assert.rejects(openRun(Sandbox, now), error);
  assert.deepEqual(calls.get, []);
  assert.equal(calls.stops, 0);
});

test("failed launch stops the new VM and preserves the launch error if cleanup fails", async () => {
  const { Sandbox, calls, vm } = sandbox();
  const failure = new Error("launch failed");
  vm.runCommand = async () => {
    throw failure;
  };
  vm.stop = async () => {
    calls.stops++;
    throw new Error("stop failed");
  };
  await assert.rejects(openRun(Sandbox, now), failure);
  assert.equal(calls.stops, 1);
});

test("the UTC date change preserves only the three-minute overlap and resets budgets", async () => {
  const midnight = Date.parse("2026-12-19T00:00:00Z");
  const name = prefix + "02";
  const listed = [stopped(1, 450_000), { name, status: "running" }];
  const overlap = sandbox(listed);
  assert.equal((await openRun(overlap.Sandbox, midnight + 179_999)).shared, true);
  assert.deepEqual(overlap.calls.get, [{ name, resume: false }]);
  assert.deepEqual(overlap.calls.create, []);
  const next = sandbox(listed);
  assert.equal((await openRun(next.Sandbox, midnight + 180_000)).shared, false);
  assert.equal(next.calls.list.length, 1);
  assert.equal(next.calls.create[0].name, "flux-kafka-2026-12-19-01");
});
