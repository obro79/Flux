// Run once from the repo with the target project's short-lived VERCEL_OIDC_TOKEN.
// stdout contains only the snapshot ID. This script never launches the Flux services.
import { execFileSync } from "node:child_process";
import { lstatSync, readFileSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const require = createRequire(new URL("../web/package.json", import.meta.url));
const { Sandbox } = require("@vercel/sandbox");
const root = fileURLToPath(new URL("../", import.meta.url));
const kafkaHash =
  "acb9961f7ec72f5ff1544afdfbcca39030f2c9ca0d80e8466cf961bd83ae2030bafc28d2577f3f1a099b39c06e6252b8886c1eaf6477f2a2aca8be8b68c0b25e";

function* sources(directory) {
  for (const entry of readdirSync(root + directory, { withFileTypes: true })) {
    if (entry.name.startsWith(".") || entry.isSymbolicLink()) continue;
    const path = directory + "/" + entry.name;
    if (entry.isDirectory()) {
      if (entry.name !== "__pycache__" && entry.name !== "replay") yield* sources(path);
    } else if (entry.isFile() && entry.name.endsWith(".py")) {
      yield { path: "/vercel/" + path, content: readFileSync(root + path) };
    }
  }
}

const setup = `
set -euo pipefail
cd /vercel
# Package installation must not start Redis or a PostgreSQL server.
if ! test -e /usr/sbin/policy-rc.d; then
  printf '#!/bin/sh\\nexit 101\\n' | sudo tee /usr/sbin/policy-rc.d >/dev/null
  sudo chmod 755 /usr/sbin/policy-rc.d
fi
sudo apt-get update -qq
sudo env DEBIAN_FRONTEND=noninteractive SYSTEMD_OFFLINE=1 apt-get install -y --no-install-recommends \\
  ca-certificates curl openjdk-21-jre-headless postgresql postgresql-common redis-server \\
  python3 python3-venv python3-dev gcc libc6-dev libpq-dev
for tool in postgres initdb; do
  command -v "$tool" >/dev/null || sudo ln -s "$(pg_config --bindir)/$tool" "/usr/local/bin/$tool"
done
python3 -m venv .venv
.venv/bin/pip install --no-cache-dir -r locked.txt --require-hashes
curl -fsSL --retry 3 https://downloads.apache.org/kafka/4.2.2/kafka_2.13-4.2.2.tgz -o /tmp/kafka.tgz
echo '${kafkaHash}  /tmp/kafka.tgz' | sha512sum -c -
sudo mkdir -p /opt/kafka
sudo tar -xzf /tmp/kafka.tgz --strip-components=1 --no-same-owner -C /opt/kafka
rm /tmp/kafka.tgz
`;

async function prepare() {
  if (!process.env.VERCEL_OIDC_TOKEN) throw new Error("Set the approved project's VERCEL_OIDC_TOKEN");
  if (!lstatSync(root + "services").isDirectory()) throw new Error("Expected a local services directory");
  const locked = execFileSync(
    "uv",
    ["export", "--frozen", "--no-dev", "--no-emit-project", "--format", "requirements-txt"],
    { cwd: root, env: { PATH: process.env.PATH, HOME: process.env.HOME } },
  );
  const files = [{ path: "/vercel/locked.txt", content: locked }, ...sources("services")];
  const sb = await Sandbox.create({
    timeout: 1200000,
    persistent: false,
    resources: { vcpus: 2 },
    image: "vercel/sandbox/ubuntu",
  });
  try {
    await sb.writeFiles(files);
    const result = await sb.runCommand({ cmd: "bash", args: ["-c", setup] });
    if (result.exitCode !== 0) {
      throw new Error(`Sandbox setup exited ${result.exitCode}: ${await result.stderr()}`);
    }
    const snapshot = await sb.snapshot({ expiration: 0 });
    console.log(snapshot.snapshotId);
  } catch (error) {
    await sb.stop().catch(() => console.error("Could not stop the builder before its timeout"));
    throw error;
  }
}

prepare().catch((error) => {
  console.error(error.message);
  process.exitCode = 1;
});
