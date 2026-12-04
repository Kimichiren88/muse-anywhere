# Sambung nanoMuse ke Muse API

nanoMuse menyokong provider OpenAI-compatible ("Compatible API"). Guna
tetapan ini untuk jadikan Muse sebagai backend di dalam nanoMuse.

## Tetapan provider

| Medan | Nilai |
|---|---|
| Label | `Muse` (atau apa-apa) |
| API Key | kunci dalam `server/.env` anda |
| Custom API Base | `https://<worker-anda>.workers.dev` |
| Auto-append /v1 | **ON** |
| API Format | **Chat Completions** (atau Responses API — kedua-duanya disokong) |
| Model | `muse` |

Selepas simpan, tekan **Refresh model list** — model `muse` patut muncul.
Kalau tidak muncul, semak `https://<worker-anda>.workers.dev/v1/models`
dengan kunci anda (patut senaraikan `muse`).

## Perkara biasa yang tersilap

- **404 `/v1/responses`:** app guna Responses API tapi server lama tiada
  endpoint itu. Versi repo ini ada kedua-dua endpoint — pastikan server
  anda versi terkini.
- **401:** kunci salah atau server direstart dengan kunci lain. Kunci di
  app mesti sama dengan `META_AI_PROXY_TOKEN` dalam `server/.env` semasa
  server mula. Kalau tukar kunci, restart server.
- **Timeout / tiada balasan:** pekerja (lihat `docs/worker-agent.md`) tidak
  jalan, atau relay tidak connected. Semak
  `https://<worker-anda>.workers.dev/__relay/status` — patut
  `{"connected":true}`. Jawapan biasa ambil **1–2 minit** — itu normal,
  bukan hang.
- **"Thinking" dalam nanoMuse:** model `muse` guna rule
  `openai-compatible-default`. Kalau app hantar parameter thinking yang
  server tidak faham, server abaikannya (tidak disimpan ke queue).

## Apa yang anda dapat

- Chat dengan Muse di dalam nanoMuse, dengan **memori penuh** Muse tentang
  anda (projek, preferensi, sejarah) — bukan AI kosong.
- "Operating the screen" dan ciri nanoMuse lain jalan seperti biasa;
  cuma backend chat-nya ialah Muse.
