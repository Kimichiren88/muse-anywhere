// muse-relay — Cloudflare Worker + Durable Object reverse tunnel.
//
// Public URL (https://<worker>.workers.dev) forwards HTTP requests through a
// single long-lived WebSocket to the VM client, which calls the local
// OpenAI-compatible server (the Muse API server on 127.0.0.1:8787) and streams the
// response back. SSE streaming is preserved: response chunks are forwarded
// as soon as they arrive, never buffered.
//
// Security: the relay does NOT add or check any auth of its own. It forwards
// the caller's Authorization header verbatim to the VM client, which passes
// it to the Muse API server. The Bearer token of the Muse API server IS the
// protection. Anyone with the public URL but no token gets a 401 from it.
//
// Framing (JSON text frames over the VM-client WebSocket):
//   DO -> client : {"type":"request","id","method","path","query","headers","body"}
//                  body is base64 or null. query includes the leading "?".
//   client -> DO : {"type":"head","id","status","headers"}
//                  {"type":"chunk","id","data"}        (data = base64)
//                  {"type":"end","id"}
//                  {"type":"error","id","message"}
//                  {"type":"hello", ...}  (client identification, ignored)
//                  {"type":"ping"} / {"type":"pong"}   (app-level heartbeat)
//
// Only one VM client is expected (single user). A new client connection
// replaces the previous one. If no client is connected, HTTP requests get
// 503 with a clear message.

import { DurableObject } from "cloudflare:workers";

const HEAD_TIMEOUT_MS = 300_000; // time to wait for the first response frame
// 300s to match the server long-poll (300s) and the Muse worker's answer
// time (~60-110s, cron every 1 minute). The original 60s made requests
// through the relay fail about half the time when the worker took >60s.
const MAX_REQUEST_BODY_BYTES = 10 * 1024 * 1024; // 10 MiB, OpenAI bodies are tiny

// Hop-by-hop / edge headers that must never be forwarded either way.
const DROP_REQUEST_HEADERS = new Set([
  "host",
  "connection",
  "content-length",
  "transfer-encoding",
  "accept-encoding", // client strips it so the upstream never gzips
  "cf-connecting-ip",
  "cf-ipcountry",
  "cf-ray",
  "cf-visitor",
  "x-forwarded-for",
  "x-forwarded-proto",
  "x-real-ip",
]);

const DROP_RESPONSE_HEADERS = new Set([
  "connection",
  "keep-alive",
  "transfer-encoding",
  "content-length", // length is unknown while streaming; runtime uses chunked
]);

function b64encode(buf) {
  // buf is an ArrayBuffer / Uint8Array
  const bytes = new Uint8Array(buf);
  let s = "";
  const CHUNK = 0x8000;
  for (let i = 0; i < bytes.length; i += CHUNK) {
    s += String.fromCharCode.apply(null, bytes.subarray(i, i + CHUNK));
  }
  return btoa(s);
}

function b64decode(str) {
  const bin = atob(str);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return bytes;
}

function timeoutPromise(ms, message) {
  return new Promise((_, reject) => {
    setTimeout(() => {
      const err = new Error(message);
      err.status = 504; // gateway timeout: VM client never answered
      reject(err);
    }, ms);
  });
}

export class RelayDO extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;
    /** Current VM client WebSocket (or null). */
    this.vmSocket = null;
    /** id -> { controller, resolveHead, rejectHead, headSettled } */
    this.pending = new Map();
    // Re-attach a socket that survived hibernation.
    for (const ws of this.ctx.getWebSockets("vm-client")) {
      this.vmSocket = ws;
    }
  }

  async fetch(request) {
    const url = new URL(request.url);

    // --- 1. VM client WebSocket upgrade -----------------------------------
    if (url.pathname === "/__relay/connect") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected a WebSocket upgrade request.", {
          status: 426,
        });
      }
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      if (this.vmSocket) {
        try {
          this.vmSocket.close(1000, "replaced by new client");
        } catch (e) {
          // already gone
        }
        this.vmSocket = null;
      }
      this.ctx.acceptWebSocket(server, ["vm-client"]);
      server.serializeAttachment({
        role: "vm-client",
        connectedAt: Date.now(),
      });
      this.vmSocket = server;
      return new Response(null, { status: 101, webSocket: client });
    }

    // --- 2. Status / info --------------------------------------------------
    if (url.pathname === "/__relay/status") {
      return Response.json({
        connected: this.vmSocket !== null,
        pending: this.pending.size,
      });
    }
    if (url.pathname === "/") {
      return new Response(
        "muse-relay: reverse tunnel to the Muse API server.\n" +
          "Use /v1/models, /v1/chat/completions, /v1/responses with the Bearer token.\n" +
          "Status: GET /__relay/status\n",
        { headers: { "content-type": "text/plain; charset=utf-8" } },
      );
    }

    // --- 3. Proxy every other request through the VM client ---------------
    if (!this.vmSocket) {
      return Response.json(
        {
          error: "relay: no VM client connected",
          hint: "start vm-client.py so it can reach the Muse API server",
        },
        { status: 503 },
      );
    }

    const id = crypto.randomUUID();

    // Read the request body fully (OpenAI request bodies are small JSON).
    let bodyB64 = null;
    if (request.method !== "GET" && request.method !== "HEAD") {
      const buf = await request.arrayBuffer();
      if (buf.byteLength > MAX_REQUEST_BODY_BYTES) {
        return Response.json(
          { error: "relay: request body too large" },
          { status: 413 },
        );
      }
      if (buf.byteLength > 0) bodyB64 = b64encode(buf);
    }

    // Forward headers verbatim, except hop-by-hop ones. Authorization (and
    // everything else the caller sent) passes through untouched.
    const headers = {};
    for (const [k, v] of request.headers) {
      if (!DROP_REQUEST_HEADERS.has(k.toLowerCase())) headers[k] = v;
    }

    // Stream that the VM client's frames will feed.
    let streamController;
    const stream = new ReadableStream({
      start(controller) {
        streamController = controller;
      },
      cancel: () => {
        // HTTP caller went away: drop the pending request and tell the VM
        // client to stop work on it (best effort).
        this.pending.delete(id);
        try {
          this.vmSocket?.send(
            JSON.stringify({ type: "abort", id }),
          );
        } catch (e) {
          // socket already gone
        }
      },
    });

    let resolveHead;
    let rejectHead;
    const headPromise = new Promise((resolve, reject) => {
      resolveHead = resolve;
      rejectHead = reject;
    });
    this.pending.set(id, {
      controller: () => streamController,
      resolveHead,
      rejectHead,
      headSettled: false,
    });

    // Send the request frame to the VM client.
    try {
      this.vmSocket.send(
        JSON.stringify({
          type: "request",
          id,
          method: request.method,
          path: url.pathname,
          query: url.search, // includes leading "?", or ""
          headers,
          body: bodyB64,
        }),
      );
    } catch (e) {
      this.pending.delete(id);
      return Response.json(
        { error: "relay: failed to send to VM client", detail: String(e) },
        { status: 502 },
      );
    }

    // Wait for the response head (status + headers), with a timeout.
    let head;
    try {
      head = await Promise.race([
        headPromise,
        timeoutPromise(
          HEAD_TIMEOUT_MS,
          "relay: VM client did not respond in time",
        ),
      ]);
    } catch (e) {
      this.pending.delete(id);
      try {
        streamController.error(e);
      } catch (_) {
        // stream already gone
      }
      // Client error (e.g. upstream down) -> 502; timeout -> 504.
      const status = (e && e.status) || 504;
      return Response.json(
        { error: String(e && e.message ? e.message : e) },
        { status },
      );
    }

    const outHeaders = {};
    for (const [k, v] of Object.entries(head.headers || {})) {
      if (!DROP_RESPONSE_HEADERS.has(k.toLowerCase())) outHeaders[k] = v;
    }
    return new Response(stream, { status: head.status, headers: outHeaders });
  }

  async webSocketMessage(ws, message) {
    let frame;
    try {
      const text =
        typeof message === "string"
          ? message
          : new TextDecoder().decode(message);
      frame = JSON.parse(text);
    } catch (e) {
      // Not JSON: ignore.
      return;
    }

    if (frame.type === "ping") {
      try {
        ws.send(JSON.stringify({ type: "pong" }));
      } catch (e) {
        // socket gone
      }
      return;
    }
    if (frame.type === "hello") {
      // Client identification; nothing to do.
      return;
    }

    const pending = this.pending.get(frame.id);
    if (!pending) return; // stale / already finished / timed out

    if (frame.type === "head") {
      if (!pending.headSettled) {
        pending.headSettled = true;
        pending.resolveHead({
          status: frame.status,
          headers: frame.headers || {},
        });
      }
      return;
    }
    if (frame.type === "chunk") {
      try {
        pending.controller().enqueue(b64decode(frame.data || ""));
      } catch (e) {
        // stream already closed/cancelled
      }
      return;
    }
    if (frame.type === "end") {
      this.pending.delete(frame.id);
      try {
        pending.controller().close();
      } catch (e) {
        // already closed
      }
      return;
    }
    if (frame.type === "error") {
      this.pending.delete(frame.id);
      const err = new Error(frame.message || "relay: VM client error");
      err.status = 502; // bad gateway: the VM client (or upstream) failed
      if (!pending.headSettled) {
        pending.headSettled = true;
        pending.rejectHead(err);
      } else {
        try {
          pending.controller().error(err);
        } catch (e) {
          // already closed
        }
      }
      return;
    }
    // Unknown frame type: ignore.
  }

  async webSocketClose(ws, code, reason, wasClean) {
    if (ws === this.vmSocket) this.vmSocket = null;
    // Fail every in-flight request: the VM client is gone.
    for (const [id, pending] of this.pending) {
      const err = new Error("relay: VM client disconnected");
      err.status = 502;
      if (!pending.headSettled) {
        pending.headSettled = true;
        pending.rejectHead(err);
      } else {
        try {
          pending.controller().error(err);
        } catch (e) {
          // already closed
        }
      }
      this.pending.delete(id);
    }
    // Reply to complete the closing handshake.
    try {
      ws.close(code, reason);
    } catch (e) {
      // already closed
    }
  }

  async webSocketError(ws, error) {
    if (ws === this.vmSocket) this.vmSocket = null;
    for (const [id, pending] of this.pending) {
      const err = new Error(
        "relay: VM client socket error: " + String(error),
      );
      err.status = 502;
      if (!pending.headSettled) {
        pending.headSettled = true;
        pending.rejectHead(err);
      } else {
        try {
          pending.controller().error(err);
        } catch (e) {
          // already closed
        }
      }
      this.pending.delete(id);
    }
  }
}

export default {
  async fetch(request, env, ctx) {
    // Single global relay instance: the one VM client + all requests share it.
    const id = env.RELAY_DO.idFromName("relay");
    const stub = env.RELAY_DO.get(id);
    return stub.fetch(request);
  },
};
