// One user action opens one stream. Never restart a VM on network failure.
export async function watchRun(receive, controller) {
  let timer;
  function watchdog() {
    clearTimeout(timer);
    timer = setTimeout(() => controller.abort(new Error("Telemetry timed out")), 32000);
  }
  watchdog();
  try {
    const res = await fetch("/api/pipeline", {
      method: "POST",
      headers: { "X-Flux-Run": "watch" },
      credentials: "omit",
      redirect: "error",
      cache: "no-store",
      signal: controller.signal,
    });
    if (res.status === 429) return { type: "error", code: "limit" };
    if (!res.ok || !res.body) throw new Error("Stream unavailable");
    const stream = res.body.pipeThrough(new TextDecoderStream()).getReader();
    let pending = "";
    while (true) {
      const { done, value } = await stream.read();
      if (done) throw new Error("Stream ended early");
      pending += value;
      const lines = pending.split("\n");
      pending = lines.pop();
      if (pending.length > 32000) throw new Error("Invalid sample");
      for (const line of lines) {
        if (!line) continue;
        const message = JSON.parse(line);
        watchdog();
        if (message.type === "end" || message.type === "error") return message;
        receive(message);
      }
    }
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}
