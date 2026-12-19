const venues = ["coinbase", "kraken", "bitstamp", "bitfinex"];
const roles = ["candles", "quotes", "indicators"];
const header = [
  "sampled_at_utc",
  ...venues.map((venue) => venue + "_published_batches"),
  ...roles.flatMap((role) => [role + "_trades", role + "_lag"]),
];

const valid = (value) => Number.isSafeInteger(value) && value >= 0;
const count = (value) => (valid(value) ? value : "");

export function telemetryCSV(samples) {
  const lines = [header.join(",")];
  for (const { sampledAt, ingestionUp, feeds, workers } of samples) {
    // Keep timestamps unsigned and four-digit, even for malformed input.
    const time =
      valid(sampledAt) && sampledAt < Date.UTC(10000, 0, 1) ? new Date(sampledAt).toISOString() : "";
    const row = [time];
    for (const venue of venues) {
      const feed = feeds?.find((item) => item?.venue === venue);
      row.push(ingestionUp === false ? "" : count(feed?.published));
    }
    for (const role of roles) {
      const worker = workers?.find((item) => item?.role === role);
      // The sampler reports zero placeholders when it cannot reach a worker.
      if (worker?.up === false) row.push("", "");
      else row.push(count(worker?.trades), count(worker?.lag));
    }
    lines.push(row.join(","));
  }
  return lines.join("\n") + "\n";
}
