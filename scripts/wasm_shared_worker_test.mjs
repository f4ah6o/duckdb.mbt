import assert from "node:assert/strict";
import { createServer } from "node:http";
import { createReadStream, existsSync, readFileSync, realpathSync } from "node:fs";
import { basename, dirname, extname, join, normalize, relative, resolve, sep } from "node:path";
import { chromium } from "@playwright/test";

const root = process.cwd();
const duckdbDist = resolve(root, "node_modules/@duckdb/duckdb-wasm/dist");
// The legacy MVP build cannot propagate native SQL exceptions; Chromium
// supports the EH build that production selectBundle() also prefers.
const wasmBundle = existsSync(join(duckdbDist, "duckdb-base.wasm")) ? "base" : "eh";

// pnpm keeps each package's dependencies next to it inside the .pnpm virtual
// store; walking realpaths finds them regardless of the installed versions.
function virtualStoreDir(packageJsonPath) {
  let dir = dirname(realpathSync(packageJsonPath));
  while (basename(dir) !== "node_modules") {
    const parent = dirname(dir);
    if (parent === dir) {
      throw new Error(`cannot locate .pnpm store for ${packageJsonPath}`);
    }
    dir = parent;
  }
  return dir;
}

function repoUrl(absPath) {
  return "/" + relative(root, absPath).split(sep).join("/");
}

function duckdbWasmPackageJson() {
  return resolve(root, "node_modules/@duckdb/duckdb-wasm/package.json");
}

function browserImportMap() {
  const wasmStore = virtualStoreDir(duckdbWasmPackageJson());
  const arrowPkgJson = join(wasmStore, "apache-arrow/package.json");
  const arrowDir = dirname(realpathSync(arrowPkgJson));
  const arrowStore = virtualStoreDir(arrowPkgJson);
  return {
    "apache-arrow": repoUrl(join(arrowDir, "Arrow.dom.mjs")),
    "tslib": repoUrl(join(arrowStore, "tslib/tslib.es6.mjs")),
    "flatbuffers": repoUrl(join(arrowStore, "flatbuffers/mjs/flatbuffers.js")),
  };
}

const mimeTypes = new Map([
  [".html", "text/html; charset=utf-8"],
  [".js", "text/javascript; charset=utf-8"],
  [".mjs", "text/javascript; charset=utf-8"],
  [".wasm", "application/wasm"],
  [".map", "application/json; charset=utf-8"],
]);

function resolveSafePath(urlPath) {
  const decoded = decodeURIComponent(urlPath.split("?")[0]);
  if (decoded === "/" || decoded === "/smoke.html") {
    return null;
  }
  const normalized = normalize(decoded).replace(/^(\.\.(\/|\\|$))+/, "");
  const fullPath = resolve(root, normalized.slice(1));
  if (fullPath !== root && !fullPath.startsWith(root + sep)) {
    throw new Error(`refusing to serve path outside repo: ${decoded}`);
  }
  return fullPath;
}

// Exercise the actual worker facade, substituting only local bundle URLs for CDN URLs.
const source = readFileSync(join(root, "src/duckdb_js.mbt"), "utf8");
const connect = source.split("extern \"js\" fn js_connect(")[1].split("///|")[0]
  .split("\n").filter(line => line.startsWith("  #|")).map(line => line.slice(4)).join("\n");
const dist = "/node_modules/@duckdb/duckdb-wasm/dist";
const bundleModule = [
  `export * from "${dist}/duckdb-browser.mjs";`,
  `export const selectBundle = () => ({`,
  `  mainModule: "${dist}/duckdb-${wasmBundle}.wasm",`,
  `  mainWorker: "${dist}/duckdb-browser-${wasmBundle}.worker.js",`,
  `});`,
].join("\n");
function smokeHtml(importMap) {
  const imports = { ...importMap, "@duckdb/duckdb-wasm": "/duckdb-wasm-shim.mjs" };
  return `<!doctype html><script type="importmap">${JSON.stringify({ imports })}</script>
  <script type="module">
    const connect = ${connect};
    const c = new Promise((ok, err) => connect(":memory:", 2, "/web/duckdb-shared-worker.js", ok, err));
    globalThis.ready = c.then(() => true);
    globalThis.query = async sql => (await (await c).conn.query(sql)).toArray().map(row => row.toJSON());
    globalThis.disconnect = async () => {
      const { conn, db, worker } = await c;
      await conn.close(); await db.terminate(); worker.terminate();
    };
  </script>`;
}

async function main() {
  if (!existsSync(duckdbDist)) {
    throw new Error("missing node_modules/@duckdb/duckdb-wasm/dist; run `pnpm install` first");
  }

  const importMap = browserImportMap();

  const server = createServer((request, response) => {
    try {
      if (request.url === "/duckdb-wasm-shim.mjs") {
        response.writeHead(200, { "content-type": "text/javascript" });
        response.end(bundleModule);
        return;
      }
      const path = resolveSafePath(request.url ?? "/");
      if (path === null) {
        response.writeHead(200, { "content-type": "text/html; charset=utf-8" });
        response.end(smokeHtml(importMap));
        return;
      }
      if (!existsSync(path)) {
        response.writeHead(404);
        response.end("not found");
        return;
      }
      response.writeHead(200, {
        "content-type": mimeTypes.get(extname(path)) ?? "application/octet-stream",
      });
      createReadStream(path).pipe(response);
    } catch (error) {
      response.writeHead(500, { "content-type": "text/plain; charset=utf-8" });
      response.end(error instanceof Error ? error.message : String(error));
    }
  });

  await new Promise((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  const port = typeof address === "object" && address ? address.port : 0;
  const url = `http://127.0.0.1:${port}/smoke.html`;

  let browser;
  try {
    browser = await chromium.launch();
    const context = await browser.newContext();
    const [a, b] = await Promise.all([context.newPage(), context.newPage()]);
    await Promise.all([a.goto(url), b.goto(url)]);
    await Promise.all([a, b].map(page => page.evaluate(() => globalThis.ready)));
    const query = (page, sql) => page.evaluate(sql => globalThis.query(sql), sql);
    await query(a, "CREATE TABLE shared_t(v INTEGER); INSERT INTO shared_t VALUES (1),(2),(3)");
    const totals = "SELECT sum(v)::INT AS s, count(*)::INT AS c FROM shared_t";
    assert.deepEqual(await query(b, totals), [{ s: 6, c: 3 }]);
    await query(b, "INSERT INTO shared_t VALUES (4)");
    assert.deepEqual(await query(a, totals), [{ s: 10, c: 4 }]);
    await b.evaluate(() => globalThis.disconnect());
    await b.close();
    assert.deepEqual(await query(a, totals), [{ s: 10, c: 4 }]);
    const late = await context.newPage();
    await late.goto(url);
    await late.evaluate(() => globalThis.ready);
    assert.deepEqual(await query(late, totals), [{ s: 10, c: 4 }]);
    await late.close();
    console.log("duckdb-wasm shared worker test passed");
  } finally {
    if (browser) {
      await browser.close();
    }
    await new Promise((resolveClose) => server.close(resolveClose));
  }
}

main().catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exit(1);
});
