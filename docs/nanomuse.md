# Connecting nanoMuse to the Muse API

nanoMuse supports OpenAI-compatible providers ("Compatible API"). Use these
settings to make Muse the backend inside nanoMuse.

## Provider settings

| Field | Value |
|---|---|
| Label | `Muse` (or anything) |
| API Key | the key in your `server/.env` |
| Custom API Base | `https://<your-worker>.workers.dev` |
| Auto-append /v1 | **ON** |
| API Format | **Chat Completions** (or Responses API — both are supported) |
| Model | `muse` |

After saving, press **Refresh model list** — the `muse` model should appear.
If it does not, check `https://<your-worker>.workers.dev/v1/models` with
your key (it should list `muse`).

## Common problems

- **404 `/v1/responses`:** the app uses the Responses API but an old server
  has no such endpoint. This repo's version has both endpoints — make sure
  your server is up to date.
- **401:** wrong key, or the server was restarted with a different key. The
  key in the app must match `META_AI_PROXY_TOKEN` in `server/.env` from
  when the server started. If you change the key, restart the server.
- **Timeout / no reply:** the worker (see `docs/worker-agent.md`) is not
  running, or the relay is not connected. Check
  `https://<your-worker>.workers.dev/__relay/status` — it should show
  `{"connected":true}`. A normal answer takes **1–2 minutes** — that is
  expected, not a hang.
- **"Thinking" in nanoMuse:** the `muse` model uses the
  `openai-compatible-default` rule. If the app sends thinking parameters
  the server does not understand, the server ignores them (they are not
  stored in the queue).

## What you get

- Chat with Muse inside nanoMuse, with Muse's **full memory** about you
  (projects, preferences, history) — not an empty AI.
- "Operating the screen" and other nanoMuse features work as usual;
  only the chat backend is Muse.
