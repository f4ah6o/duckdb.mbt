import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import vm from "node:vm";

// The bridge is a SharedWorker script, so it cannot be imported. Run the real
// file in a vm context with a fake engine to test the message protocol without
// a browser; this is the only test that can see the INSTANTIATE queue on the
// pinned duckdb-wasm version, whose worker serializes requests internally.
const source = readFileSync(resolve(process.cwd(), "web/duckdb-shared-worker.js"), "utf8");

function loadBridge(workerUrl = "engine.js") {
  const engine = [];
  const sandbox = {
    URL,
    Set,
    Map,
    Error,
    console,
    self: {
      location: {
        href:
          "http://app.test/duckdb-shared-worker.js" +
          (workerUrl === null ? "" : "?worker=" + encodeURIComponent(workerUrl)),
      },
    },
  };
  sandbox.importScripts = (url) => {
    assert.equal(url, workerUrl);
    sandbox.onmessage = (event) => engine.push(event.data);
  };
  vm.createContext(sandbox);
  vm.runInContext(source, sandbox, { filename: "duckdb-shared-worker.js" });
  return { self: sandbox.self, engine };
}

function makePort() {
  const received = [];
  return {
    received,
    closed: false,
    onmessage: null,
    start() {},
    close() {
      this.closed = true;
    },
    postMessage(message, transfer) {
      received.push({ message, transfer: transfer || [] });
    },
  };
}

function attach(bridge, port) {
  bridge.self.onconnect({ ports: [port] });
  assert.equal(typeof port.onmessage, "function", "port handler installed");
}

function send(port, message) {
  port.onmessage({ data: message });
}

function reply(bridge, request, type, data) {
  bridge.self.postMessage({ messageId: 99, requestId: request.messageId, type, data });
}

const instantiate = { messageId: 0, type: "INSTANTIATE", data: ["module.wasm", null] };

// A second tab that arrives while the engine is loading must wait for the first
// INSTANTIATE reply instead of being handed an immediate OK.
{
  const bridge = loadBridge();
  const a = makePort();
  const b = makePort();
  attach(bridge, a);
  attach(bridge, b);
  send(a, instantiate);
  assert.equal(bridge.engine.length, 1, "first INSTANTIATE is forwarded");
  send(b, { ...instantiate });
  assert.equal(bridge.engine.length, 1, "second INSTANTIATE is not forwarded");
  assert.equal(b.received.length, 0, "waiting tab is not answered before the reply");
  reply(bridge, bridge.engine[0], "OK", null);
  assert.deepEqual(
    [a.received[0].message.type, a.received[0].message.requestId],
    ["OK", 0],
  );
  assert.deepEqual(
    [b.received[0].message.type, b.received[0].message.requestId],
    ["OK", 0],
  );
  const c = makePort();
  attach(bridge, c);
  send(c, { ...instantiate });
  assert.equal(bridge.engine.length, 1, "late tab reuses the running engine");
  assert.equal(c.received[0].message.type, "OK");
}

// An INSTANTIATE error releases the waiters with that error and allows a retry.
{
  const bridge = loadBridge();
  const a = makePort();
  const b = makePort();
  attach(bridge, a);
  attach(bridge, b);
  send(a, instantiate);
  send(b, { ...instantiate });
  const failure = { name: "Error", message: "no wasm" };
  reply(bridge, bridge.engine[0], "ERROR", failure);
  assert.equal(a.received.at(-1).message.type, "ERROR");
  assert.equal(b.received.at(-1).message.type, "ERROR");
  assert.equal(b.received.at(-1).message.data.message, "no wasm");
  const c = makePort();
  attach(bridge, c);
  send(c, { ...instantiate });
  assert.equal(bridge.engine.length, 2, "a retry after failure is forwarded");
}

// The tab that sent INSTANTIATE may disconnect before the engine replies.
{
  const bridge = loadBridge();
  const a = makePort();
  const b = makePort();
  attach(bridge, a);
  attach(bridge, b);
  send(a, instantiate);
  send(b, { ...instantiate });
  send(a, { type: "__duckdb_disconnect" });
  assert.equal(a.closed, true);
  reply(bridge, bridge.engine[0], "OK", null);
  assert.equal(a.received.length, 0, "disconnected tab is not answered");
  assert.equal(b.received.length, 1, "waiting tab is still released");
  assert.equal(b.received[0].message.type, "OK");
}

// Replies route by rewritten id; two tabs share the same client-side messageId.
{
  const bridge = loadBridge();
  const a = makePort();
  const b = makePort();
  attach(bridge, a);
  attach(bridge, b);
  send(a, instantiate);
  reply(bridge, bridge.engine[0], "OK", null);
  send(a, { messageId: 1, type: "CONNECT", data: null });
  send(b, { messageId: 1, type: "CONNECT", data: null });
  const [first, second] = bridge.engine.slice(1);
  assert.notEqual(first.messageId, second.messageId);
  const transfer = new ArrayBuffer(4);
  bridge.self.postMessage(
    { messageId: 0, requestId: first.messageId, type: "CONNECTION_INFO", data: { id: 11 } },
    [transfer],
  );
  bridge.self.postMessage(
    { messageId: 0, requestId: second.messageId, type: "CONNECTION_INFO", data: { id: 22 } },
  );
  assert.deepEqual(a.received.at(-1).message.data, { id: 11 });
  assert.deepEqual(b.received.at(-1).message.data, { id: 22 });
  assert.equal(a.received.at(-1).message.requestId, 1);
  assert.equal(b.received.at(-1).message.requestId, 1);
  assert.equal(a.received.at(-1).transfer.length, 1, "transfer list is forwarded");
}

// A broken bridge script reports the load failure instead of hanging.
{
  const bridge = loadBridge(null);
  const a = makePort();
  attach(bridge, a);
  send(a, { messageId: 5, type: "INSTANTIATE", data: ["module.wasm", null] });
  assert.equal(bridge.engine.length, 0);
  assert.equal(a.received.length, 1);
  assert.deepEqual([a.received[0].message.type, a.received[0].message.requestId], ["ERROR", 5]);
  assert.match(a.received[0].message.data.message, /missing \?worker= parameter/);
}

console.log("duckdb shared worker bridge protocol test passed");