// Local preview of the directory produced by scripts.build_site.
import { readFile, realpath } from "node:fs/promises";
import { createServer } from "node:http";
import { extname, join } from "node:path";
import { pathToFileURL } from "node:url";

const [, , directory, portArg = "4173"] = process.argv;
const port = Number(portArg);
if (!directory || !Number.isInteger(port) || port < 1 || port > 65535) {
  console.error("Usage: node scripts/serve_site.mjs <built directory> [port]");
  process.exit(1);
}

const root = await realpath(directory);
const config = JSON.parse(await readFile(join(root, "vercel.json"), "utf8"));
const headers = (config.headers ?? [])
  .filter((rule) => rule.source === "/(.*)")
  .flatMap((rule) => rule.headers);
const handlers = new Map();
const endpoints = ["quotes", "history"];
// Local preview should never allocate cloud compute by default.
if (process.env.FLUX_PREVIEW_SANDBOX === "1" && process.env.VERCEL_OIDC_TOKEN) endpoints.push("pipeline");
for (const name of endpoints) {
  const module = await import(pathToFileURL(join(root, "api", name + ".mjs")).href);
  handlers.set("/api/" + name, module.default);
}

const mime = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".gz": "application/gzip",
  ".json": "application/json",
  ".woff2": "font/woff2",
  ".txt": "text/plain; charset=utf-8",
};

function respond(res, code, body) {
  res.writeHead(code, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(body);
}

async function preview(req, res) {
  for (const { key, value } of headers) res.setHeader(key, value);
  // Inspect the raw path before URL normalization can discard traversal segments.
  const [raw, query] = req.url.split(/\?(.*)/s);
  let path;
  try {
    path = decodeURIComponent(raw);
  } catch {
    return respond(res, 400, "Invalid path");
  }

  const handler = handlers.get(path);
  if (path === "/api/pipeline" && !handler) return respond(res, 503, "Cloud preview is disabled");
  if (handler) {
    const params = new URLSearchParams(query);
    req.query = Object.create(null);
    for (const key of new Set(params.keys())) {
      const values = params.getAll(key);
      req.query[key] = values.length === 1 ? values[0] : values;
    }
    res.status = (code) => {
      res.statusCode = code;
      return res;
    };
    res.json = (data) => {
      res.setHeader("Content-Type", "application/json; charset=utf-8");
      res.end(JSON.stringify(data));
    };
    return handler(req, res);
  }

  if (!["GET", "HEAD"].includes(req.method)) {
    res.setHeader("Allow", "GET, HEAD");
    return respond(res, 405, "Method not allowed");
  }
  if (path === "/") path = "/index.html";
  if (path === "/lab") path = "/lab.html";
  const asset = /^\/[\w-][\w.-]*\.(html|css|mjs|svg)$/.test(path);
  const font = /^\/fonts\/[\w-][\w.-]*\.(woff2|txt)$/.test(path);
  const extra = [
    "/robots.txt",
    "/preview.png",
    "/router-study.csv.gz",
    "/policy-study.csv.gz",
    "/policy-repeat.csv.gz",
    "/router-example.json",
    "/router-decision-example.json",
  ];
  if (!asset && !font && !extra.includes(path)) return respond(res, 404, "Not found");

  const file = join(root, path);
  if ((await realpath(file)) !== file) return respond(res, 404, "Not found");
  const data = await readFile(file);
  res.setHeader("Content-Type", mime[extname(file)]);
  res.setHeader("Content-Length", data.length);
  res.end(req.method === "HEAD" ? undefined : data);
}

createServer((req, res) => {
  preview(req, res).catch((error) => {
    if (res.headersSent) return res.destroy();
    if (error.code === "ENOENT") return respond(res, 404, "Not found");
    console.error(error);
    respond(res, 500, "Preview failed");
  });
}).listen(port, "127.0.0.1", () => console.log(`http://127.0.0.1:${port}/`));
