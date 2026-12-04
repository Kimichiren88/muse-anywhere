#!/usr/bin/env python3
"""Muse API — server OpenAI-compatible yang dijawab oleh Muse sendiri.

Corak queue:
  - Server tulis request ke queue/pending/<id>.json
  - Ejen pekerja (cth cron setiap 1 minit — lihat docs/worker-agent.md)
    jawab dan tulis queue/done/<id>.json
  - Server long-poll queue/done/ dan balas format OpenAI.

Endpoint:
  GET  /health               -> {"status":"ok"}
  GET  /v1/models            -> model "muse" sahaja
  POST /v1/chat/completions  -> Bearer auth, queue, long-poll 300s, JSON atau SSE
  POST /v1/responses         -> Bearer auth, queue yang sama, balas format
                               OpenAI Responses API (JSON atau SSE)

Stdlib sahaja. Threaded (ThreadingHTTPServer).
Token dibaca dari pemboleh ubah persekitaran META_AI_PROXY_TOKEN, atau fail
.env di sebelah server.py — jangan print nilai token dalam log.
Jana kunci sendiri, cth: openssl rand -hex 24
"""

import json
import logging
import os
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BASE = Path(__file__).resolve().parent
QUEUE = BASE / "queue"
PENDING = QUEUE / "pending"
DONE = QUEUE / "done"
PROCESSING = QUEUE / "processing"
LOG_FILE = BASE / "server.log"
ENV_FILE = BASE / ".env"  # salin .env.example ke .env dan isi kunci sendiri
PORT = int(os.environ.get("MUSE_API_PORT", "8787"))

POLL_INTERVAL = 1.0      # saat antara semakan queue/done
POLL_TIMEOUT = 300.0     # saat maksimum tunggu jawapan pekerja
CHUNK_CHARS = 60         # saiz potongan teks untuk SSE

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()],
)
log = logging.getLogger("muse-api-v2")


def load_token() -> str:
    """Baca META_AI_PROXY_TOKEN dari .env (fallback env)."""
    token = os.environ.get("META_AI_PROXY_TOKEN", "")
    if token:
        return token.strip()
    try:
        for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("META_AI_PROXY_TOKEN="):
                return line.split("=", 1)[1].strip()
    except FileNotFoundError:
        pass
    return ""


API_TOKEN = load_token()
if not API_TOKEN:
    log.warning("META_AI_PROXY_TOKEN tidak dijumpai — semua request akan 401")


def ensure_dirs():
    for d in (PENDING, DONE, PROCESSING):
        d.mkdir(parents=True, exist_ok=True)


def estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4)


def split_chunks(text: str, size: int = CHUNK_CHARS):
    """Pecah teks jadi potongan kecil pada sempadan perkataan."""
    if not text:
        return []
    words = text.split(" ")
    chunks, cur = [], ""
    for w in words:
        piece = (cur + " " + w) if cur else w
        if len(piece) > size and cur:
            chunks.append(cur)
            cur = w
        else:
            cur = piece
    if cur:
        chunks.append(cur)
    return chunks


def responses_input_to_messages(inp):
    """Tukar `input` Responses API jadi senarai messages gaya chat.

    `input` boleh jadi string, atau senarai item {role, content} di mana
    content pula boleh jadi string atau senarai bahagian {type, text}.
    """
    if isinstance(inp, str):
        return [{"role": "user", "content": inp}] if inp else []
    if isinstance(inp, list):
        msgs = []
        for item in inp:
            if not isinstance(item, dict):
                continue
            # Item jenis lain (cth function_call_output) — langkau.
            if item.get("type") and item.get("type") not in ("message",):
                continue
            role = item.get("role", "user")
            content = item.get("content")
            if isinstance(content, str):
                text = content
            elif isinstance(content, list):
                parts = []
                for p in content:
                    if isinstance(p, dict) and p.get("type") in ("input_text", "text"):
                        parts.append(str(p.get("text", "")))
                text = " ".join(parts)
            else:
                text = ""
            msgs.append({"role": role, "content": text})
        return msgs
    return []


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # --- helpers ------------------------------------------------------
    def _send_json(self, status: int, obj: dict):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, status: int, err_type: str, message: str):
        self._send_json(status, {"error": {"type": err_type, "message": message}})

    def _check_auth(self) -> bool:
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return False
        return auth[7:].strip() == API_TOKEN and API_TOKEN != ""

    def log_message(self, fmt, *args):
        # Log ringkas tanpa dedah header Authorization / token.
        log.info("%s %s", self.command, self.path)

    def _read_body(self):
        """Baca body JSON. Balas False (dan hantar 400) kalau tidak sah."""
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        raw = self.rfile.read(length) if length > 0 else b""
        try:
            return json.loads(raw.decode("utf-8")) if raw else {}
        except (json.JSONDecodeError, UnicodeDecodeError):
            self._send_error(400, "invalid_request", "body bukan JSON yang sah")
            return None

    def _enqueue(self, messages, model, temperature, max_tokens, stream):
        """Tulis request ke queue/pending, pulangkan req_id."""
        req_id = uuid.uuid4().hex
        request = {
            "id": req_id,
            "model": model or "muse",
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
            "stream": stream,
            "created": int(time.time()),
        }
        # Tulis secara atomik (temp + rename).
        tmp = PENDING / (req_id + ".tmp")
        final = PENDING / (req_id + ".json")
        tmp.write_text(json.dumps(request, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, final)
        log.info("request %s diqueue (stream=%s, mesej=%d)", req_id, stream, len(messages))
        return req_id, request

    def _wait_answer(self, req_id: str):
        """Long-poll queue/done/<id>.json. Pulangkan content atau None."""
        done_file = DONE / (req_id + ".json")
        deadline = time.monotonic() + POLL_TIMEOUT
        content = None
        while time.monotonic() < deadline:
            if done_file.exists():
                try:
                    content = json.loads(done_file.read_text(encoding="utf-8")).get("content")
                except (json.JSONDecodeError, OSError, UnicodeDecodeError) as e:
                    log.warning("done %s rosak: %s", req_id, e)
                    content = None
                try:
                    done_file.unlink()
                except OSError:
                    pass
                break
            time.sleep(POLL_INTERVAL)
        if content is None:
            log.warning("request %s timeout selepas %.0fs", req_id, POLL_TIMEOUT)
        else:
            log.info("request %s dijawab (%d aksara)", req_id, len(content))
        return content

    def _timeout_error(self):
        self._send_error(
            504, "timeout",
            "Muse belum jawab dalam 300 saat — cuba lagi sebentar (pekerja cron jalan setiap 1 minit)",
        )

    # --- GET ----------------------------------------------------------
    def do_GET(self):
        if self.path == "/health":
            self._send_json(200, {"status": "ok"})
        elif self.path == "/":
            self._send_json(200, {
                "service": "muse-api",
                "backend": "muse",
                "endpoints": ["/health", "/v1/models", "/v1/chat/completions", "/v1/responses"],
            })
        elif self.path == "/v1/models":
            self._send_json(200, {
                "object": "list",
                "data": [{
                    "id": "muse",
                    "object": "model",
                    "created": int(time.time()),
                    "owned_by": "muse",
                }],
            })
        else:
            self._send_error(404, "not_found", "laluan tidak wujud: %s" % self.path)

    # --- POST ---------------------------------------------------------
    def do_POST(self):
        if self.path == "/v1/chat/completions":
            self._handle_chat_completions()
        elif self.path == "/v1/responses":
            self._handle_responses()
        else:
            self._send_error(404, "not_found", "laluan tidak wujud: %s" % self.path)

    def _handle_chat_completions(self):
        if not self._check_auth():
            self._send_error(401, "authentication_error", "missing or invalid API key")
            return
        body = self._read_body()
        if body is None:
            return

        messages = body.get("messages")
        if not isinstance(messages, list) or not messages:
            self._send_error(400, "invalid_request", "messages mesti senarai tidak kosong")
            return

        stream = bool(body.get("stream", False))
        req_id, request = self._enqueue(
            messages,
            body.get("model"),
            body.get("temperature"),
            body.get("max_tokens"),
            stream,
        )
        content = self._wait_answer(req_id)
        if content is None:
            self._timeout_error()
            return
        self._reply_chat(req_id, request, content, stream)

    def _handle_responses(self):
        if not self._check_auth():
            self._send_error(401, "authentication_error", "missing or invalid API key")
            return
        body = self._read_body()
        if body is None:
            return

        # instructions (system prompt) -> mesej system di depan.
        messages = []
        instructions = body.get("instructions")
        if isinstance(instructions, str) and instructions:
            messages.append({"role": "system", "content": instructions})

        converted = responses_input_to_messages(body.get("input"))
        if not converted:
            self._send_error(400, "invalid_request", "input mesti string atau senarai item tidak kosong")
            return
        messages.extend(converted)

        stream = bool(body.get("stream", False))
        max_tokens = body.get("max_output_tokens", body.get("max_tokens"))
        req_id, request = self._enqueue(
            messages,
            body.get("model"),
            body.get("temperature"),
            max_tokens,
            stream,
        )
        content = self._wait_answer(req_id)
        if content is None:
            self._timeout_error()
            return
        self._reply_responses(req_id, request, content, stream)

    # --- balasan chat completions -------------------------------------
    def _reply_chat(self, req_id: str, request: dict, content: str, stream: bool):
        created = int(time.time())
        prompt_text = " ".join(
            str(m.get("content", "")) for m in request["messages"] if isinstance(m, dict)
        )
        usage = {
            "prompt_tokens": estimate_tokens(prompt_text),
            "completion_tokens": estimate_tokens(content),
            "total_tokens": estimate_tokens(prompt_text) + estimate_tokens(content),
        }
        chat_id = "chatcmpl-" + req_id

        if not stream:
            self._send_json(200, {
                "id": chat_id,
                "object": "chat.completion",
                "created": created,
                "model": "muse",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }],
                "usage": usage,
            })
            return

        # SSE: hantar potongan kecil, akhiri [DONE], kemudian tutup sambungan
        # (Connection: close supaya client tahu respons tamat — tanpa
        # Content-Length, keep-alive buat curl tunggu selama-lamanya).
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()

        def emit(obj):
            line = "data: " + json.dumps(obj, ensure_ascii=False) + "\n\n"
            self.wfile.write(line.encode("utf-8"))
            self.wfile.flush()

        emit({
            "id": chat_id, "object": "chat.completion.chunk", "created": created,
            "model": "muse",
            "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}],
        })
        for piece in split_chunks(content):
            emit({
                "id": chat_id, "object": "chat.completion.chunk", "created": created,
                "model": "muse",
                "choices": [{"index": 0, "delta": {"content": piece}, "finish_reason": None}],
            })
        emit({
            "id": chat_id, "object": "chat.completion.chunk", "created": created,
            "model": "muse",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        })
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()

    # --- balasan Responses API ----------------------------------------
    def _reply_responses(self, req_id: str, request: dict, content: str, stream: bool):
        created = int(time.time())
        prompt_text = " ".join(
            str(m.get("content", "")) for m in request["messages"] if isinstance(m, dict)
        )
        usage = {
            "input_tokens": estimate_tokens(prompt_text),
            "output_tokens": estimate_tokens(content),
            "total_tokens": estimate_tokens(prompt_text) + estimate_tokens(content),
        }
        resp_id = "resp_" + req_id
        msg_id = "msg_" + req_id
        item = {
            "type": "message",
            "id": msg_id,
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": content, "annotations": []}],
        }
        response_obj = {
            "id": resp_id,
            "object": "response",
            "created_at": created,
            "model": "muse",
            "status": "completed",
            "output": [item],
            "usage": usage,
        }

        if not stream:
            self._send_json(200, response_obj)
            return

        # SSE format Responses API: response.created -> output_item.added ->
        # output_text.delta (per chunk) -> output_text.done -> output_item.done
        # -> response.completed -> [DONE]. Connection: close seperti chat SSE.
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()

        def emit(obj):
            line = "data: " + json.dumps(obj, ensure_ascii=False) + "\n\n"
            self.wfile.write(line.encode("utf-8"))
            self.wfile.flush()

        emit({
            "type": "response.created",
            "response": {
                "id": resp_id, "object": "response", "created_at": created,
                "model": "muse", "status": "in_progress", "output": [],
            },
        })
        emit({
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {
                "type": "message", "id": msg_id, "role": "assistant",
                "status": "in_progress", "content": [],
            },
        })
        for piece in split_chunks(content):
            emit({
                "type": "response.output_text.delta",
                "item_id": msg_id, "output_index": 0, "content_index": 0,
                "delta": piece,
            })
        emit({
            "type": "response.output_text.done",
            "item_id": msg_id, "output_index": 0, "content_index": 0,
            "text": content,
        })
        emit({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": item,
        })
        emit({"type": "response.completed", "response": response_obj})
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


def main():
    ensure_dirs()
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    server.daemon_threads = True
    log.info("muse-api mendengar di 127.0.0.1:%d (token dimuat: %s)", PORT, bool(API_TOKEN))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
