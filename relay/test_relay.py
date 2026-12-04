#!/usr/bin/env python3
"""End-to-end mock test for vm-client.py (no Cloudflare, no real Worker).

Spins up:
  1. A mock Muse API server on 127.0.0.1:<port> (ThreadingHTTPServer) that
     serves /v1/models and /v1/chat/completions (SSE streaming, chunked).
  2. A mock Durable Object WebSocket server on 127.0.0.1:<port> (ws://)
     that speaks the same framing as worker.js.
  3. vm-client.py as a subprocess, pointed at both mocks.

Checks:
  - GET /v1/models returns 200 with the right JSON body (auth forwarded).
  - POST /v1/chat/completions stream:true streams SSE chunks in order and
    the FIRST chunk arrives well before the upstream finishes sending
    (proves no buffering).
  - A request without Authorization gets the upstream 401 (header
    passthrough is verbatim).
  - App-level ping gets a pong.
  - A request while the upstream is down yields an "error" frame.

Usage: python3 test_relay.py
Exit code 0 = all checks passed.
"""

import base64
import hashlib
import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
CLIENT = os.path.join(HERE, "vm-client.py")

MODELS_BODY = {
    "object": "list",
    "data": [
        {"id": "meta-ai", "object": "model"},
        {"id": "meta-ai-fast", "object": "model"},
    ],
}
SSE_PIECES = [
    '{"choices":[{"delta":{"content":"Hello"}}]}',
    '{"choices":[{"delta":{"content":" world"}}]}',
    '{"choices":[{"delta":{"content":"!"}}]}',
    '{"choices":[{"finish_reason":"stop"}]}',
    "[DONE]",
]
SSE_DELAY = 0.25  # seconds between SSE chunks from the mock upstream
API_KEY = "testkey-123"


# --------------------------------------------------------------------------
# Mock Muse API server (HTTP)
# --------------------------------------------------------------------------
class MockUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _auth_ok(self):
        return self.headers.get("Authorization") == "Bearer " + API_KEY

    def do_GET(self):
        if self.path == "/v1/models":
            if not self._auth_ok():
                self._send_json(401, {"error": "unauthorized"})
                return
            self._send_json(200, MODELS_BODY)
            return
        self._send_json(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        try:
            req = json.loads(raw.decode("utf-8") or "{}")
        except Exception:
            req = {}
        if self.path == "/v1/chat/completions":
            if not self._auth_ok():
                self._send_json(401, {"error": "unauthorized"})
                return
            if req.get("stream"):
                self._send_sse()
            else:
                self._send_json(
                    200,
                    {"choices": [{"message": {"content": "Hello world!"}}]},
                )
            return
        self._send_json(404, {"error": "not found"})

    def _send_json(self, status, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_sse(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        for piece in SSE_PIECES:
            data = ("data: %s\n\n" % piece).encode("utf-8")
            self.wfile.write(("%x\r\n" % len(data)).encode("ascii"))
            self.wfile.write(data)
            self.wfile.write(b"\r\n")
            self.wfile.flush()
            time.sleep(SSE_DELAY)
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()


# --------------------------------------------------------------------------
# Mock Durable Object WebSocket server (server side of RFC 6455)
# --------------------------------------------------------------------------
class MockDO:
    def __init__(self, host="127.0.0.1", port=0):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.listen(1)
        self.port = self.sock.getsockname()[1]
        self.conn = None
        self.connected = threading.Event()
        self.frames = []  # (arrival_time, parsed_json_or_None, raw_opcode)
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def _read_exact(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.conn.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("closed")
            buf += chunk
        return buf

    def _run(self):
        self.conn, _ = self.sock.accept()
        self.conn.settimeout(15)
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.conn.recv(4096)
            if not chunk:
                return
            buf += chunk
        key = None
        for line in buf.split(b"\r\n"):
            if line.lower().startswith(b"sec-websocket-key:"):
                key = line.split(b":", 1)[1].strip().decode("ascii")
        accept = base64.b64encode(
            hashlib.sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()
            ).digest()
        ).decode()
        self.conn.sendall(
            (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Sec-WebSocket-Accept: %s\r\n\r\n" % accept
            ).encode()
        )
        self.connected.set()
        try:
            while not self.stop.is_set():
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
                    self._send_raw(0xA, payload)
                    continue
                if opcode == 0x8:
                    return
                if opcode == 0x1:
                    try:
                        frame = json.loads(payload.decode("utf-8"))
                    except Exception:
                        frame = None
                    with self.lock:
                        self.frames.append((time.time(), frame, opcode))
        except Exception:
            pass

    def _send_raw(self, opcode, payload):
        header = bytearray([0x80 | opcode])
        n = len(payload)
        if n < 126:
            header.append(n)
        elif n < 65536:
            header.append(126)
            header += struct.pack(">H", n)
        else:
            header.append(127)
            header += struct.pack(">Q", n)
        self.conn.sendall(bytes(header) + payload)

    def send(self, frame):
        self._send_raw(0x1, json.dumps(frame).encode("utf-8"))

    def frames_of_type(self, ftype, since=0.0):
        with self.lock:
            return [
                (t, f)
                for (t, f, _op) in self.frames
                if f and f.get("type") == ftype and t >= since
            ]

    def wait_for(self, ftype, rid, timeout=10.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            for (t, f) in self.frames_of_type(ftype):
                if f.get("id") == rid:
                    return t, f
            time.sleep(0.02)
        return None, None

    def wait_for_end(self, rid, timeout=15.0):
        return self.wait_for("end", rid, timeout)

    def close(self):
        self.stop.set()
        try:
            if self.conn:
                self.conn.close()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


# --------------------------------------------------------------------------
# Test driver
# --------------------------------------------------------------------------
def main():
    results = []

    def check(name, ok, detail=""):
        results.append((name, ok, detail))
        print(("PASS " if ok else "FAIL ") + name + ((" — " + detail) if detail else ""))

    upstream = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
    up_port = upstream.server_address[1]
    threading.Thread(target=upstream.serve_forever, daemon=True).start()

    mock_do = MockDO()
    mock_do.start()

    env = dict(os.environ)
    env["RELAY_URL"] = "ws://127.0.0.1:%d/__relay/connect" % mock_do.port
    env["RELAY_PROXY"] = ""  # direct localhost, no shim in the test
    env["UPSTREAM"] = "http://127.0.0.1:%d" % up_port
    client = subprocess.Popen(
        [sys.executable, CLIENT],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    try:
        if not mock_do.connected.wait(timeout=15):
            check("client connects to relay", False, "no WS connection in 15s")
            return 1
        check("client connects to relay", True)
        time.sleep(0.5)  # let the hello frame arrive

        # --- Test 1: GET /v1/models, auth forwarded ----------------------
        rid1 = "test-models-1"
        mock_do.send(
            {
                "type": "request",
                "id": rid1,
                "method": "GET",
                "path": "/v1/models",
                "query": "",
                "headers": {"authorization": "Bearer " + API_KEY},
                "body": None,
            }
        )
        t_head, head = mock_do.wait_for("head", rid1, timeout=10)
        ok = bool(head) and head.get("status") == 200
        check("GET /v1/models -> 200", ok, "head=%s" % (head,))
        body = b""
        if ok:
            deadline = time.time() + 10
            while time.time() < deadline:
                t_end, _ = mock_do.wait_for("end", rid1, timeout=2)
                chunks = mock_do.frames_of_type("chunk")
                body = b"".join(
                    base64.b64decode(f["data"])
                    for (_t, f) in chunks
                    if f.get("id") == rid1
                )
                if t_end:
                    break
            try:
                parsed = json.loads(body.decode("utf-8"))
                check(
                    "models body matches mock",
                    parsed == MODELS_BODY,
                    "body=%s" % body.decode("utf-8", "replace")[:120],
                )
            except Exception as e:
                check("models body matches mock", False, "parse error: %s" % e)

        # --- Test 2: SSE streaming, first chunk arrives early ------------
        rid2 = "test-sse-1"
        t_sent = time.time()
        mock_do.send(
            {
                "type": "request",
                "id": rid2,
                "method": "POST",
                "path": "/v1/chat/completions",
                "query": "",
                "headers": {
                    "authorization": "Bearer " + API_KEY,
                    "content-type": "application/json",
                },
                "body": base64.b64encode(
                    json.dumps(
                        {"model": "meta-ai", "stream": True, "messages": []}
                    ).encode()
                ).decode(),
            }
        )
        t_head2, head2 = mock_do.wait_for("head", rid2, timeout=10)
        ok2 = bool(head2) and head2.get("status") == 200
        check("POST stream -> 200 + event-stream", ok2, "head=%s" % (head2,))
        first_chunk_at = None
        deadline = time.time() + 15
        sse_body = b""
        while time.time() < deadline:
            # Wait for the stream to finish, THEN (re-)collect the chunks
            # that arrived during the wait — collecting before the wait
            # races with the still-streaming chunks.
            t_end2, _ = mock_do.wait_for("end", rid2, timeout=2)
            chunks = [
                (t, f)
                for (t, f) in mock_do.frames_of_type("chunk")
                if f.get("id") == rid2
            ]
            if chunks:
                first_chunk_at = chunks[0][0]
                sse_body = b"".join(
                    base64.b64decode(f["data"]) for (_t, f) in chunks
                )
            if t_end2:
                break
        total_sse_time = len(SSE_PIECES) * SSE_DELAY  # ~1.25s upstream
        first_delay = (
            (first_chunk_at - t_sent) if first_chunk_at else None
        )
        check(
            "first SSE chunk arrives early (streaming, not buffered)",
            first_delay is not None and first_delay < total_sse_time * 0.8,
            "first chunk after %.2fs, upstream total ~%.2fs"
            % (first_delay if first_delay is not None else -1, total_sse_time),
        )
        pieces_ok = all(
            ("data: %s" % p).encode() in sse_body for p in SSE_PIECES
        )
        check(
            "all SSE pieces arrive in order",
            pieces_ok and sse_body.count(b"data: ") == len(SSE_PIECES),
            "body=%s" % sse_body.decode("utf-8", "replace")[:160],
        )

        # --- Test 3: missing auth -> upstream 401 passes through ---------
        rid3 = "test-auth-1"
        mock_do.send(
            {
                "type": "request",
                "id": rid3,
                "method": "GET",
                "path": "/v1/models",
                "query": "",
                "headers": {},
                "body": None,
            }
        )
        _t, head3 = mock_do.wait_for("head", rid3, timeout=10)
        check(
            "no Authorization -> 401 from upstream",
            bool(head3) and head3.get("status") == 401,
            "head=%s" % (head3,),
        )
        mock_do.wait_for("end", rid3, timeout=5)

        # --- Test 4: app-level ping -> pong -------------------------------
        n_before = len(mock_do.frames_of_type("pong"))
        mock_do.send({"type": "ping"})
        deadline = time.time() + 5
        got_pong = False
        while time.time() < deadline:
            if len(mock_do.frames_of_type("pong")) > n_before:
                got_pong = True
                break
            time.sleep(0.05)
        check("ping -> pong", got_pong)

        # --- Test 5: upstream down -> error frame ------------------------
        upstream.shutdown()
        upstream.server_close()
        rid5 = "test-down-1"
        mock_do.send(
            {
                "type": "request",
                "id": rid5,
                "method": "GET",
                "path": "/v1/models",
                "query": "",
                "headers": {"authorization": "Bearer " + API_KEY},
                "body": None,
            }
        )
        _t, err = mock_do.wait_for("error", rid5, timeout=15)
        check(
            "upstream down -> error frame",
            bool(err) and "error" in (err or {}).get("type", ""),
            "frame=%s" % (err,),
        )
    finally:
        client.terminate()
        try:
            out, _ = client.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            client.kill()
            out, _ = client.communicate()
        mock_do.close()
        try:
            upstream.shutdown()
        except Exception:
            pass
        if os.environ.get("RELAY_TEST_VERBOSE"):
            print("--- client log ---")
            print(out)

    failed = [r for r in results if not r[1]]
    print("\n%d/%d checks passed" % (len(results) - len(failed), len(results)))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
