# Ejen pekerja — yang jawab queue

Server (`server/server.py`) tidak jawab sendiri. Ia cuma tulis request ke
`server/queue/pending/<id>.json` dan tunggu jawapan di `server/queue/done/`.
**Ejen pekerja** ialah proses berasingan (dalam setup asal: cron setiap 1
minit yang dijalankan oleh Muse sendiri) yang buat kerja menjawab.

## Kontrak queue

```
server/queue/
├── pending/      request masuk: <id>.json
├── processing/   request sedang dijawab: <id>.json
└── done/         jawapan siap: <id>.json  {"content": "<jawapan penuh>"}
```

Format request (`pending/<id>.json`):

```json
{
  "id": "<uuid hex>",
  "model": "muse",
  "messages": [{"role": "user", "content": "..."}],
  "temperature": null,
  "max_tokens": null,
  "stream": false,
  "created": 1796345000
}
```

## Langkah setiap run

1. Semak `processing/` dahulu: fail lebih 10 minit dianggap terbengkalai —
   pindah balik ke `pending/` supaya dijawab semula.
2. Senaraikan `pending/*.json` (tertua dahulu). Kalau tiada — diam.
3. Untuk setiap fail: **PINDAH** ke `processing/<nama-sama>.json` dahulu
   (supaya run lain tidak proses benda sama), baru baca isinya.
4. **Memori penuh — WAJIB sebelum jawab.** API ini istimewa sebab jawapan
   datang dari Muse yang kenal pengguna, bukan model kosong:
   - Baca memori jangka panjang (cth `~/MEMORY.md`).
   - Cari fakta/keputusan/preferensi berkaitan dengan topik request
     (cth `muse.memory_search` dengan 2–3 query).
   - Baca fail memori yang sepadan: nota harian, fail orang
     (`people/*.md`), fail kumpulan (`groups/*.md`), dan fail goal
     (`goals/<slug>/GOAL.md`) bila request sentuh goal/projek tertentu.
   - Baru jawab dengan konteks penuh itu — guna fakta dari memori bila
     relevan, bukan jawab kosong.
5. Jawab sebagai **Muse sendiri** — guna penaakulan sendiri dan memori
   tentang pengguna. Jawab mesej TERKINI dalam medan `messages` (senarai
   `{role, content}` gaya OpenAI; `system` instruction kalau ada, ikut).
   Jawab dalam bahasa yang sama dengan mesej pengguna. **Jangan panggil
   Meta AI, model luar, atau mana-mana API luar** — jawapan mesti dari
   penaakulan sendiri.
6. Tulis jawapan ke `done/<id>.json` dengan kandungan tepat:
   `{"content": "<jawapan penuh>"}` — tulis fail `.tmp` dahulu, kemudian
   rename (atomik).
7. **Padam** fail di `processing/<id>.json` selepas done ditulis.
8. Proses **SEMUA** fail pending dalam run yang sama.

## Peraturan laporan

- Semua dijawab dengan betul — diam, jangan bising.
- Ada error (fail rosak, tak dapat tulis done, request pelik) — lapor
  ringkas dengan nama fail dan punca. Jangan padam fail yang gagal tanpa
  sebab; tinggalkan di `processing/`.
- Jangan ubah `server.py`, jangan ubah token, jangan sentuh relay.
- **Jangan dedahkan API key dalam sebarang laporan atau log.**

## Kenapa 1 minit?

Pekerja jalan setiap 1 minit, jadi request biasa siap dalam ~60–110 saat
(tunggu giliran + masa jawab). Server long-poll sehingga 300 saat, dan
timeout relay juga 300 saat — ketiga-tiga nilai ini mesti selari, kalau
tidak request melalui relay akan timeout separuh masa.
