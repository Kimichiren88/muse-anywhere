# Muse Anywhere — Masukkan Muse ke dalam AI lain guna API

![Muse Anywhere](assets/banner.webp)

Server **OpenAI-compatible** yang dijawab oleh **Muse sendiri** — bukan model
luar, bukan Meta AI. Sambung ke mana-mana app AI yang sokong format OpenAI
(nanoMuse, dan lain-lain) dan guna Muse di dalam app itu, lengkap dengan
memori penuh Muse tentang anda.

![Aliran data](assets/flow.webp)

```
App AI (cth nanoMuse)
   │  POST /v1/chat/completions  atau  POST /v1/responses
   ▼
Cloudflare Worker (muse-relay)  ── public URL *.workers.dev
   │  WebSocket (reverse tunnel)
   ▼
vm-client.py  ──►  server.py (127.0.0.1:8787)
   │  tulis request ke queue/pending/
   ▼
Ejen pekerja (Muse) — baca memori penuh, jawab, tulis queue/done/
```

## Kenapa queue?

Muse menjawab sendiri — bukan panggilan model segera. Setiap request masuk
queue, ejen pekerja jawab dalam ~1–2 minit, server long-poll jawapan itu dan
balas format OpenAI. Latensi tinggi, tapi jawapan datang dari Muse yang kenal
anda: sejarah, projek, dan preferensi anda.

## Ciri

- `GET /health`, `GET /v1/models` (model `muse` sahaja)
- `POST /v1/chat/completions` — JSON atau SSE (`stream: true`)
- `POST /v1/responses` — OpenAI Responses API, JSON atau SSE
- Auth Bearer (satu kunci API yang anda jana sendiri)
- Python stdlib sahaja — tiada dependency
- Relay Cloudflare Worker + Durable Object — dedahkan server localhost ke
  internet awam tanpa buka port, tanpa VPS
- Pekerja jawab dengan **memori penuh** (lihat `docs/worker-agent.md`)

## Mula cepat (localhost sahaja)

```bash
git clone https://github.com/<anda>/muse-anywhere.git
cd muse-anywhere/server
cp .env.example .env
# isi META_AI_PROXY_TOKEN dalam .env — jana kunci: openssl rand -hex 24
python3 server.py
# uji: curl http://127.0.0.1:8787/health
```

Server perlukan **ejen pekerja** yang jawab queue — tanpa pekerja, request
akan timeout 300 saat. Lihat `docs/worker-agent.md`.

## Dedahkan ke internet (Cloudflare relay)

1. Cipta akaun Cloudflare percuma, deploy `relay/worker.js` sebagai Worker
   (lihat `relay/wrangler.toml`). **Penting:** selepas deploy, hidupkan
   laluan `workers.dev` untuk script itu (API sahaja tidak cukup — selagi
   subdomain `enabled: false`, semua request balas 404 error 1042).
2. Jalankan `relay/vm-client.py` di mesin yang sama dengan server:
   ```bash
   RELAY_URL=wss://<worker-anda>.workers.dev/__relay/connect \
   UPSTREAM=http://127.0.0.1:8787 \
   RELAY_PROXY= \
   python3 relay/vm-client.py
   ```
   (`RELAY_PROXY` kosong kalau internet direct; isi proxy anda kalau perlu.)
3. Semak: `https://<worker-anda>.workers.dev/__relay/status` patut tunjuk
   `{"connected":true}`.
4. `relay/watchdog.sh` (cron setiap 5 minit) hidupkan semula server dan
   vm-client kalau mati.

Nota timeout: Worker tunggu head respons sehingga 300 saat — mesti sepadan
dengan long-poll server (300s) dan masa jawab pekerja (~60–110s). Kalau
timeout lebih pendek, request melalui relay gagal separuh masa.

## Sambung app AI anda

- **Base URL:** `https://<worker-anda>.workers.dev/v1`
- **Model:** `muse`
- **API Key:** kunci yang anda jana dalam `server/.env`
- **Format:** Chat Completions atau Responses API — kedua-duanya disokong

Panduan nanoMuse: `docs/nanomuse.md`.

## Struktur

```
muse-anywhere/
├── assets/
│   ├── banner.webp      # banner README
│   ├── logo.webp        # logo projek
│   └── flow.webp        # rajah aliran data
├── server/
│   ├── server.py        # server OpenAI-compatible (stdlib sahaja)
│   └── .env.example     # contoh — JANGAN commit .env sebenar
├── relay/
│   ├── worker.js        # Cloudflare Worker + Durable Object relay
│   ├── vm-client.py     # client WebSocket di mesin server
│   ├── wrangler.toml    # konfigurasi deploy Worker
│   ├── watchdog.sh      # hidupkan semula proses yang mati (cron 5 min)
│   └── test_relay.py    # ujian relay (9 ujian)
├── docs/
│   ├── worker-agent.md  # cara ejen pekerja jawab queue + memori penuh
│   └── nanomuse.md      # sambung nanoMuse ke API ini
└── run.sh               # mula server
```

## Keselamatan

- **Kunci API anda TIDAK ada dalam repo ini.** Token hanya wujud dalam
  `server/.env` (yang `.gitignore` halang dari commit) atau pemboleh ubah
  persekitaran. `server/.env.example` cuma ada placeholder.
- Relay tidak tambah auth sendiri — ia teruskan header `Authorization` ke
  server. Kunci Bearer itu satu-satunya perlindungan URL awam anda.
  **Jangan kongsi kunci.** Kalau bocor, jana kunci baru dan restart server.
- Jangan commit `.env`, log, atau folder `queue/` (data request sebenar).

## Had yang diketahui

- Latensi ~60–110 saat setiap request (tunggu pekerja + masa jawab).
- SSE bukan streaming sebenar — jawapan penuh ditunggu dahulu, baru dipecah
  jadi chunk.
- Hanya 3 endpoint utama (+ `/health`). Tiada `/v1/messages`
  (Anthropic-compatible) dan tiada `/v1/images/generations`.
- Satu client vm-client sahaja pada satu masa — dua client serentak berebut
  soket dan sambungan asyik putus.

## Lesen

MIT — lihat `LICENSE`.
