#!/usr/bin/env python3
"""VM client for the Cloudflare muse-relay.

Connects OUT from the VM to the Worker over WSS and serves proxied HTTP
requests by calling the local OpenAI-compatible server (the Muse API server) on
http://127.0.0.1:8787, streaming the response back frame by frame (SSE
safe: chunks are forwarded as soon as they arrive).

Stdlib only — no `websockets` package needed. Implements the WebSocket
protocol directly (RFC 6455) over a TLS socket that is tunnelled through
the local forward proxy shim.

Configuration (environment):
  RELAY_URL   wss://<worker>.workers.dev/__relay/connect   (required)
  UPSTREAM    http://127.0.0.1:8787                        (default)
  RELAY_PROXY http://127.0.0.1:18080                       (default; "" = direct)
              The proxy shim adds Proxy-Authorization itself from its own
              environment, so this client never handles the proxy password.

Framing (JSON text frames; see worker.js for the full contract):
  DO -> client : {"type":"request","id","method","path","query","headers","body"}
  client -> DO : {"type":"head","id","status","headers"}
                 {"type":"chunk","id","data"}   (base64)
                 {"type":"end","id"}
                 {"type":"error","id","message"}
                 {"type":"hello",...} / {"type":"ping"} / {"type":"pong"}

Security: the Authorization header from the public caller is forwarded
verbatim to the local server. This client adds no auth of its own.
"""

import base64
import hashlib
import http.client
import json
import os
import random
import signal
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.parse

RELAY_URL = os.environ.get(
    "RELAY_URL", "wss://muse-relay.<subdomain>.workers.dev/__relay/connect"
)
UPSTREAM = os.environ.get("UPSTREAM", "http://127.0.0.1:8787")
RELAY_PROXY = os.environ.get("RELAY_PROXY", "http://127.0.0.1:18080")

PING_INTERVAL = 30.0       # client-initiated app-level ping, seconds
PONG_TIMEOUT = 75.0        # no pong within this long after a ping -> reconnect
IDLE_RECONNECT = 120.0     # no frame at all for this long -> reconnect
CHUNK_SIZE = 16384
UPSTREAM_TIMEOUT = 300     # seconds for one upstream call (matches the server's 300s long-poll)
BACKOFF = [1, 2, 4, 8, 15, 30]  # seconds, capped at last value

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# Hop-by-hop headers stripped before calling the upstream (http.client sets
# Host / Content-Length itself; accept-encoding is dropped so the upstream
# never gzips, which keeps streaming simple).
DROP_UPSTREAM_HEADERS = {
    "host",
    "connection",
    "content-length",
    "transfer-encoding",
    "accept-encoding",
}


def log(msg):
    print(
        "[%s] %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg),
        flush=True,
    )


class WSProtoError(Exception):
    pass


class WSClient:
    """Minimal RFC 6455 client: CONNECT via proxy, TLS, handshake, frames."""

    def __init__(self, url, proxy_url):
        self.url = url
        self.proxy_url = proxy_url
        self.sock = None
        self.send_lock = threading.Lock()
        self.closed = False

    # -- connection ------------------------------------------------------
    def connect(self):
        u = urllib.parse.urlparse(self.url)
        if u.scheme not in ("ws", "wss"):
            raise WSProtoError("RELAY_URL must be ws:// or wss://")
        host = u.hostname
        port = u.port or (443 if u.scheme == "wss" else 80)
        path = u.path or "/"
        if u.query:
            path += "?" + u.query

        if self.proxy_url:
            raw = self._connect_via_proxy(host, port)
        else:
            raw = socket.create_connection((host, port), timeout=15)

        if u.scheme == "wss":
            ctx = ssl.create_default_context()
            self.sock = ctx.wrap_socket(raw, server_hostname=host)
        else:
            self.sock = raw
        self.sock.settimeout(10)
        self._handshake(host, port, path)
        self.closed = False

    def _connect_via_proxy(self, host, port):
        p = urllib.parse.urlparse(self.proxy_url)
        s = socket.create_connection((p.hostname, p.port or 8080), timeout=15)
        req = (
            "CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n"
            % (host, port, host, port)
        )
        s.sendall(req.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = s.recv(4096)
            if not chunk:
                raise WSProtoError("proxy closed CONNECT without a response")
            buf += chunk
            if len(buf) > 65536:
                raise WSProtoError("proxy response too large")
        status = buf.split(b"\r\n", 1)[0].decode("iso-8859-1", "")
        if " 200" not in status:
            raise WSProtoError("proxy CONNECT failed: %s" % status)
        return s

    def _handshake(self, host, port, path):
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            "GET %s HTTP/1.1\r\n"
            "Host: %s:%d\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Key: %s\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
            % (path, host, port, key)
        )
        self.sock.sendall(req.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise WSProtoError("handshake closed without a response")
            buf += chunk
            if len(buf) > 65536:
                raise WSProtoError("handshake response too large")
        head = buf.split(b"\r\n\r\n", 1)[0].decode("iso-8859-1", "")
        lines = head.split("\r\n")
        if " 101" not in lines[0]:
            raise WSProtoError("handshake failed: %s" % lines[0])
        accept = None
        for line in lines[1:]:
            if line.lower().startswith("sec-websocket-accept:"):
                accept = line.split(":", 1)[1].strip()
        expect = base64.b64encode(
            hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
        ).decode("ascii")
        if accept != expect:
            raise WSProtoError("handshake Sec-WebSocket-Accept mismatch")

    # -- frames ------------------------------------------------------------
    def send_text(self, text):
        self._send_frame(0x1, text.encode("utf-8"))

    def send_pong(self, payload=b""):
        self._send_frame(0xA, payload)

    def send_close(self, code=1000, reason=""):
        payload = struct.pack(">H", code) + reason.encode("utf-8")
        self._send_frame(0x8, payload)

    def _send_frame(self, opcode, payload):
        mask = os.urandom(4)
        n = len(payload)
        header = bytearray([0x80 | opcode])
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header += struct.pack(">H", n)
        else:
            header.append(0x80 | 127)
            header += struct.pack(">Q", n)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        with self.send_lock:
            if self.closed:
                raise WSProtoError("socket closed")
            self.sock.sendall(bytes(header) + mask + masked)

    def _read_exact(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise WSProtoError("socket closed while reading frame")
            buf += chunk
        return buf

    def recv_message(self):
        """Return (opcode, payload) for one complete message.

        Handles fragmentation and control frames. Raises WSProtoError on
        close or socket error. Ping frames are answered automatically.
        """
        fragments = []
        while True:
            hdr = self._read_exact(2)
            fin = hdr[0] & 0x80
            opcode = hdr[0] & 0x0F
            masked = hdr[1] & 0x80
            ln = hdr[1] & 0x7F
            if ln == 126:
                ln = struct.unpack(">H", self._read_exact(2))[0]
            elif ln == 127:
                ln = struct.unpack(">Q", self._read_exact(8))[0]
            mask = self._read_exact(4) if masked else None
            payload = self._read_exact(ln) if ln else b""
            if mask:
                payload = bytes(
                    b ^ mask[i % 4] for i, b in enumerate(payload)
                )
            if opcode == 0x9:  # ping -> pong
                self.send_pong(payload)
                continue
            if opcode == 0xA:  # pong
                return (0xA, payload)
            if opcode == 0x8:  # close
                try:
                    self.send_close(1000, "")
                except Exception:
                    pass
                raise WSProtoError("websocket closed by peer")
            if opcode == 0x0:  # continuation
                fragments.append(payload)
                if fin:
                    return (0x1, b"".join(fragments))
                continue
            if opcode in (0x1, 0x2):
                if fin:
                    return (opcode, payload)
                fragments.append(payload)
                continue
            # Unknown opcode: ignore the frame.
            continue

    def close(self):
        self.closed = True
        try:
            if self.sock is not None:
                self.sock.close()
        except Exception:
            pass


class RelayClient:
    def __init__(self, relay_url, upstream, proxy_url):
        self.relay_url = relay_url
        self.upstream = upstream
        self.proxy_url = proxy_url
        self.ws = None
        self.stop = threading.Event()
        self.last_frame_at = 0.0
        self.last_pong_at = 0.0
        self.request_queue = []
        self.queue_cond = threading.Condition()
        self.worker = threading.Thread(
            target=self._worker_loop, daemon=True, name="upstream-worker"
        )

    # -- main loop ---------------------------------------------------------
    def run(self):
        self.worker.start()
        backoff_idx = 0
        while not self.stop.is_set():
            try:
                self._serve_once()
                backoff_idx = 0  # clean session resets backoff
            except Exception as e:
                log("connection lost: %s" % e)
            finally:
                self._close_ws()
            if self.stop.is_set():
                break
            delay = BACKOFF[min(backoff_idx, len(BACKOFF) - 1)]
            backoff_idx += 1
            log("reconnecting in %ss ..." % delay)
            self.stop.wait(delay)

    def _serve_once(self):
        ws = WSClient(self.relay_url, self.proxy_url)
        ws.connect()
        self.ws = ws
        self.last_frame_at = time.time()
        self.last_pong_at = time.time()
        log("connected to relay: %s" % self.relay_url)
        ws.send_text(
            json.dumps(
                {
                    "type": "hello",
                    "client": "vm-client.py",
                    "version": "1.0",
                    "upstream": self.upstream,
                }
            )
        )
        ping_thread = threading.Thread(
            target=self._ping_loop, args=(ws,), daemon=True, name="pinger"
        )
        ping_thread.start()
        try:
            while not self.stop.is_set():
                try:
                    opcode, payload = ws.recv_message()
                except socket.timeout:
                    self._check_idle()
                    continue
                except WSProtoError:
                    raise
                self.last_frame_at = time.time()
                if opcode == 0xA:  # pong
                    self.last_pong_at = time.time()
                    continue
                if opcode != 0x1:
                    continue
                try:
                    frame = json.loads(payload.decode("utf-8"))
                except Exception:
                    continue
                if frame.get("type") == "request":
                    with self.queue_cond:
                        self.request_queue.append(frame)
                        self.queue_cond.notify()
                elif frame.get("type") == "pong":
                    self.last_pong_at = time.time()
                elif frame.get("type") == "ping":
                    # Answer an app-level ping from the DO (the DO itself
                    # never sends one today, but be robust if it does).
                    try:
                        self._send({"type": "pong"})
                    except Exception:
                        pass
                # "ping" from DO is answered inside recv_message via pong;
                # DO "pong" handled above.
        finally:
            self._close_ws()

    def _check_idle(self):
        now = time.time()
        if now - self.last_frame_at > IDLE_RECONNECT:
            raise WSProtoError(
                "idle for %.0fs, reconnecting" % (now - self.last_frame_at)
            )

    def _ping_loop(self, ws):
        while not self.stop.is_set() and ws is self.ws:
            self.stop.wait(PING_INTERVAL)
            if self.stop.is_set() or ws is not self.ws:
                return
            try:
                ws.send_text(json.dumps({"type": "ping"}))
            except Exception:
                return
            if time.time() - self.last_pong_at > PONG_TIMEOUT:
                log("no pong for %.0fs, reconnecting" % PONG_TIMEOUT)
                try:
                    ws.close()
                except Exception:
                    pass
                return

    def _close_ws(self):
        ws, self.ws = self.ws, None
        if ws is not None:
            ws.close()

    def _send(self, frame):
        ws = self.ws
        if ws is None:
            raise WSProtoError("not connected")
        ws.send_text(json.dumps(frame))

    # -- upstream worker -----------------------------------------------------
    def _worker_loop(self):
        while not self.stop.is_set():
            with self.queue_cond:
                while not self.request_queue and not self.stop.is_set():
                    self.queue_cond.wait(timeout=1.0)
                if self.stop.is_set():
                    return
                frame = self.request_queue.pop(0)
            self._handle_request(frame)

    def _handle_request(self, frame):
        rid = frame.get("id")
        if not rid:
            return
        method = frame.get("method", "GET")
        path = frame.get("path", "/")
        query = frame.get("query") or ""
        headers = dict(frame.get("headers") or {})
        for h in list(headers):
            if h.lower() in DROP_UPSTREAM_HEADERS:
                headers.pop(h, None)
        body = None
        if frame.get("body"):
            try:
                body = base64.b64decode(frame["body"])
            except Exception as e:
                self._send_safe(
                    {"type": "error", "id": rid, "message": "bad body: %s" % e}
                )
                return

        up = urllib.parse.urlparse(self.upstream)
        conn = http.client.HTTPConnection(
            up.hostname, up.port or 80, timeout=UPSTREAM_TIMEOUT
        )
        try:
            conn.request(method, path + query, body=body, headers=headers)
            resp = conn.getresponse()
            rheaders = {}
            for k, v in resp.getheaders():
                lk = k.lower()
                if lk in ("content-length", "transfer-encoding", "connection"):
                    continue
                rheaders[lk] = v
            self._send(
                {"type": "head", "id": rid, "status": resp.status,
                 "headers": rheaders}
            )
            # Stream the body as it arrives. read1() returns as soon as any
            # data is available instead of waiting for a full buffer, which
            # is what keeps SSE streaming instead of batching it.
            while True:
                try:
                    chunk = resp.read1(CHUNK_SIZE)
                except AttributeError:
                    chunk = resp.read(CHUNK_SIZE)
                if not chunk:
                    break
                self._send(
                    {
                        "type": "chunk",
                        "id": rid,
                        "data": base64.b64encode(chunk).decode("ascii"),
                    }
                )
            self._send({"type": "end", "id": rid})
        except Exception as e:
            self._send_safe(
                {"type": "error", "id": rid, "message": "%s: %s" % (type(e).__name__, e)}
            )
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def _send_safe(self, frame):
        try:
            self._send(frame)
        except Exception as e:
            log("failed to send frame %s: %s" % (frame.get("type"), e))


def main():
    relay_url = RELAY_URL
    if "<subdomain>" in relay_url or not relay_url:
        print(
            "Set RELAY_URL to the deployed Worker URL, e.g.\n"
            "  RELAY_URL=wss://muse-relay.<subdomain>.workers.dev/__relay/connect\n"
            "  RELAY_PROXY=http://127.0.0.1:18080 python3 vm-client.py",
            file=sys.stderr,
        )
        return 2
    client = RelayClient(relay_url, UPSTREAM, RELAY_PROXY)

    def _shutdown(signum, _frame):
        log("signal %d, shutting down" % signum)
        client.stop.set()
        client._close_ws()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)
    log("vm-client starting; relay=%s upstream=%s" % (relay_url, UPSTREAM))
    client.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
