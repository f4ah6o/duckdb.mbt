// SharedWorker entry that hosts one duckdb-wasm engine for every tab.
//
// Serve this file from the page origin and create it with
//   new SharedWorker("/duckdb-shared-worker.js?worker=<duckdb worker script>")
// Every tab that names the same URL joins the same worker, so they share one
// engine and one set of connections. See the README "SharedWorker" section.
"use strict";

const ports = new Set();
const routes = new Map();
const instantiateWaiters = [];
let nextProxyId = 1;
let instantiateState = "none";
let instantiateProxyId = 0;

const workerUrl = new URL(self.location.href).searchParams.get("worker");

function replyOK(port, messageId) {
  try {
    port.postMessage({ messageId: 0, requestId: messageId, type: "OK", data: null });
  } catch {
    // The requesting tab closed before the reply could be delivered.
  }
}

function replyError(port, messageId, data) {
  try {
    port.postMessage({ messageId: 0, requestId: messageId, type: "ERROR", data });
  } catch {
    // The requesting tab closed before the reply could be delivered.
  }
}

// duckdb-wasm's worker entry replies through globalThis.postMessage. In a
// SharedWorker that global is shared by every port, so route each reply back
// to the port whose request produced it.
self.postMessage = function (message, transfer) {
  if (!message || typeof message !== "object") return;
  // The INSTANTIATE reply also releases tabs that arrived while it was running.
  if (message.requestId && message.requestId === instantiateProxyId) {
    if (message.type === "OK") {
      instantiateState = "done";
      for (const waiter of instantiateWaiters.splice(0)) {
        replyOK(waiter.port, waiter.messageId);
      }
    } else if (message.type === "ERROR") {
      instantiateState = "none";
      const data = message.data || { name: "Error", message: "duckdb instantiation failed" };
      for (const waiter of instantiateWaiters.splice(0)) {
        replyError(waiter.port, waiter.messageId, data);
      }
    }
  }
  const route = message.requestId ? routes.get(message.requestId) : undefined;
  if (!route) {
    // Late replies for disconnected clients must not reach other connections.
    // PROGRESS_UPDATE carries requestId 0, so it cannot be attributed to a tab
    // and is dropped here; the MoonBit API exposes no execution-progress hook.
    if (message.type !== "LOG") return;
    for (const port of ports) {
      try {
        port.postMessage(message);
      } catch {
        // A closed tab must not interrupt delivery to the others.
      }
    }
    return;
  }
  if (message.type !== "INSTANTIATE_PROGRESS" && message.type !== "PROGRESS_UPDATE") {
    routes.delete(message.requestId);
  }
  try {
    route.port.postMessage({ ...message, requestId: route.id }, transfer || []);
  } catch (error) {
    // The requesting tab closed while the request was in flight.
  }
};

let loadError = null;
try {
  if (!workerUrl) throw new Error("duckdb shared worker: missing ?worker= parameter");
  importScripts(workerUrl);
} catch (error) {
  loadError = error;
}

self.onconnect = function (event) {
  const port = event.ports[0];
  ports.add(port);
  port.onmessage = function (messageEvent) {
    const message = messageEvent.data;
    if (!message || typeof message !== "object") return;
    if (message.type === "__duckdb_disconnect") {
      ports.delete(port);
      for (const [id, route] of routes) {
        if (route.port === port) routes.delete(id);
      }
      for (let i = instantiateWaiters.length - 1; i >= 0; i = i - 1) {
        if (instantiateWaiters[i].port === port) instantiateWaiters.splice(i, 1);
      }
      port.close();
      return;
    }
    if (loadError) {
      replyError(port, message.messageId, {
        name: loadError.name || "Error",
        message: loadError.message || String(loadError),
      });
      return;
    }
    if (message.type === "INSTANTIATE") {
      if (instantiateState === "done") {
        replyOK(port, message.messageId);
        return;
      }
      if (instantiateState === "pending") {
        // Older duckdb-wasm workers do not serialize messages, so a CONNECT
        // sent before instantiation finishes would see no bindings. Hold this
        // tab until the first INSTANTIATE replies, then answer it with OK.
        instantiateWaiters.push({ port, messageId: message.messageId });
        return;
      }
      instantiateState = "pending";
    }
    const proxyId = nextProxyId++;
    if (message.type === "INSTANTIATE") instantiateProxyId = proxyId;
    routes.set(proxyId, { port, id: message.messageId, type: message.type });
    globalThis.onmessage({ data: { ...message, messageId: proxyId } });
  };
  port.start();
};