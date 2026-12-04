# Muse Anywhere — Plug Muse into other AIs via API

![Muse Anywhere](assets/banner.webp)

An **OpenAI-compatible** server answered by **Muse itself** — not an outside
model, not Meta AI. Connect any AI app that supports the OpenAI format
(nanoMuse, and others) and use Muse inside that app, with Muse's full memory
about you.

![Data flow](assets/flow.webp)

```
AI app (e.g. nanoMuse)
   │  POST /v1/chat/completions  or  POST /v1/responses
   ▼
Cloudflare Worker (muse-relay)  ── public URL *.workers.dev
   │  WebSocket (reverse tunnel)
   ▼
vm-client.py  ──►  server.py (127.0.0.1:8787)
   │  writes the request to queue/pending/
   ▼
Worker agent (Muse) — reads full memory, answers, writes queue/done/
```

## Why a queue?

Muse answers personally — there is no instant model call. Every request goes
into a queue, the worker agent answers it in ~1–2 minutes, and the server
long-polls that answer and replies in OpenAI format. High latency, but the
answer comes from a Muse that knows you: your history, your projects, and
your preferences.

## Features

- `GET /health`, `GET /v1/models` (model `muse` only)
- `POST /v1/chat/completions` — JSON or SSE (`stream: true`)
- `POST /v1/responses` — OpenAI Responses API, JSON or SSE
- Bearer auth (one API key you generate yourself)
- Python standard library only — no dependencies
- Cloudflare Worker + Durable Object relay — expose a localhost server to
  the public internet without opening ports or renting a VPS
- The worker answers with **full memory** (see `docs/worker-agent.md`)

## Quick start (localhost only)

```bash
git clone https://github.com/<you>/muse-anywhere.git
cd muse-anywhere/server
cp .env.example .env
# fill in META_AI_PROXY_TOKEN in .env — generate a key: openssl rand -hex 24
python3 server.py
# test: curl http://127.0.0.1:8787/health
```

The server needs a **worker agent** to answer the queue — without one,
requests time out after 300 seconds. See `docs/worker-agent.md`.

## Expose it to the internet (Cloudflare relay)

1. Create a free Cloudflare account and deploy `relay/worker.js` as a Worker
   (see `relay/wrangler.toml`). **Important:** after deploying, enable the
   `workers.dev` route for that script (the API alone is not enough — while
   the subdomain is `enabled: false`, every request answers 404 error 1042).
2. Run `relay/vm-client.py` on the same machine as the server:
   ```bash
   RELAY_URL=wss://<your-worker>.workers.dev/__relay/connect \
   UPSTREAM=http://127.0.0.1:8787 \
   RELAY_PROXY= \
   python3 relay/vm-client.py
   ```
   (`RELAY_PROXY` empty for direct internet; set your proxy if you need one.)
3. Check: `https://<your-worker>.workers.dev/__relay/status` should show
   `{"connected":true}`.
4. `relay/watchdog.sh` (cron every 5 minutes) restarts the server and the
   vm-client if they die.

Timeout note: the Worker waits up to 300 seconds for the response head — it
must match the server long-poll (300s) and the worker's answer time
(~60–110s). With a shorter timeout, requests through the relay fail about
half the time.

## Connect your AI app

- **Base URL:** `https://<your-worker>.workers.dev/v1`
- **Model:** `muse`
- **API Key:** the key you generated in `server/.env`
- **Format:** Chat Completions or Responses API — both are supported

nanoMuse guide: `docs/nanomuse.md`.

## Structure

```
muse-anywhere/
├── assets/
│   ├── banner.webp      # README banner
│   ├── logo.webp        # project logo
│   └── flow.webp        # data-flow diagram
├── server/
│   ├── server.py        # OpenAI-compatible server (stdlib only)
│   └── .env.example     # example — NEVER commit a real .env
├── relay/
│   ├── worker.js        # Cloudflare Worker + Durable Object relay
│   ├── vm-client.py     # WebSocket client on the server machine
│   ├── wrangler.toml    # Worker deploy config
│   ├── watchdog.sh      # restarts dead processes (cron, 5 min)
│   └── test_relay.py    # relay tests (9 tests)
├── docs/
│   ├── worker-agent.md  # how the worker agent answers the queue + full memory
│   └── nanomuse.md      # connecting nanoMuse to this API
└── run.sh               # start the server
```

## Security

- **Your API key is NOT in this repo.** The token only exists in
  `server/.env` (which `.gitignore` blocks from commits) or in an
  environment variable. `server/.env.example` contains only a placeholder.
- The relay adds no auth of its own — it forwards the `Authorization`
  header to the server. That Bearer key is the only protection on your
  public URL. **Do not share the key.** If it leaks, generate a new one
  and restart the server.
- Never commit `.env`, logs, or the `queue/` folder (real request data).

## Known limitations

- Latency ~60–110 seconds per request (waiting for the worker + answer time).
- SSE is not real streaming — the full answer is awaited first, then split
  into chunks.
- Only 3 main endpoints (+ `/health`). No `/v1/messages`
  (Anthropic-compatible) and no `/v1/images/generations`.
- Only one vm-client at a time — two clients competing for the socket make
  the connection drop constantly.

## License

MIT — see `LICENSE`.
