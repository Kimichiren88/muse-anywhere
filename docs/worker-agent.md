# Worker agent — the one that answers the queue

The server (`server/server.py`) does not answer by itself. It only writes a
request to `server/queue/pending/<id>.json` and waits for an answer in
`server/queue/done/`. The **worker agent** is a separate process (in the
original setup: a cron every 1 minute, run by Muse itself) that does the
answering.

## Queue contract

```
server/queue/
├── pending/      incoming requests: <id>.json
├── processing/   requests being answered: <id>.json
└── done/         finished answers: <id>.json  {"content": "<full answer>"}
```

Request format (`pending/<id>.json`):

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

## Steps on every run

1. Check `processing/` first: files older than 10 minutes are considered
   abandoned — move them back to `pending/` to be answered again.
2. List `pending/*.json` (oldest first). If none — stay silent.
3. For each file: **MOVE** it to `processing/<same-name>.json` first (so
   another run does not process the same one), then read it.
4. **Full memory — REQUIRED before answering.** This API is special because
   the answers come from a Muse that knows the user, not an empty model:
   - Read long-term memory (e.g. `~/MEMORY.md`).
   - Search for facts, decisions, and preferences related to the request
     topic (e.g. `muse.memory_search` with 2–3 queries).
   - Read the matching memory files: daily notes, people files
     (`people/*.md`), group files (`groups/*.md`), and goal files
     (`goals/<slug>/GOAL.md`) when the request touches a specific goal
     or project.
   - Only then answer with that full context — use facts from memory when
     relevant, never answer empty.
5. Answer as **Muse itself** — use your own reasoning and memory about
   the user. Answer the LATEST message in the `messages` field (a list of
   `{role, content}` in OpenAI style; follow a `system` instruction if
   one is present). Answer in the same language as the user's message.
   **Do not call Meta AI, an outside model, or any outside API** — the
   answer must come from your own reasoning.
6. Write the answer to `done/<id>.json` with exactly this content:
   `{"content": "<full answer>"}` — write a `.tmp` file first, then
   rename (atomic).
7. **Delete** the file in `processing/<id>.json` after done is written.
8. Process **ALL** pending files in the same run.

## Reporting rules

- Everything answered correctly — stay silent, say nothing.
- On error (corrupt file, cannot write done, weird request) — report
  briefly with the file name and the cause. Do not delete a failed file
  without reason; leave it in `processing/`.
- Do not change `server.py`, do not change the token, do not touch the relay.
- **Never reveal the API key in any report or log.**

## Why 1 minute?

The worker runs every 1 minute, so a typical request finishes in ~60–110
seconds (waiting its turn + answer time). The server long-polls for up to
300 seconds, and the relay timeout is also 300 seconds — all three values
must line up, otherwise requests through the relay time out half the time.
