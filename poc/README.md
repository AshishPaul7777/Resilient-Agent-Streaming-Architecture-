# Resumable Streaming Agent POC

Demonstrates a resumable SSE architecture: the backend hands back a
`thread_id`/`stream_id` immediately, generation runs in a background RQ
worker (independent of any browser connection), and a single Redis Stream
is both the durable replay buffer and the live tail — so a dropped
connection never loses or restarts generation.

Round 2 adds the pieces needed for this to look like a real agent
deployment: Postgres-backed multi-turn conversation history, session-token
ownership on threads/streams, a two-instance + nginx setup proving the
design is stateless at the app tier, RQ retry with a partial-failure
retry-suppression rule (see `worker.py`), and Redis AOF durability.

## Prerequisites

- Docker (for Postgres + Redis), or manual local installs of both
- nginx (for the multi-instance demo)
- Python 3.11+
- Node 18+
- A Gemini API key from Google AI Studio

## Setup

```bash
cd poc/backend
python -m venv .venv && .venv/Scripts/activate   # or source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in GEMINI_API_KEY
```

```bash
cd poc/frontend
npm install
```

## Run

1. **Postgres + Redis**: `docker compose -f poc/docker-compose.yml up -d`
   (Redis runs with `poc/redis.conf` — AOF durability enabled — via the compose file. If running Redis manually instead: `redis-server poc/redis.conf`.)
2. **Two backend instances** (proves the app tier is stateless — all state lives in Redis/Postgres, so either instance can serve any reconnect):
   ```bash
   cd poc/backend
   uvicorn main:app --port 8001
   uvicorn main:app --port 8002   # separate terminal
   ```
3. **nginx front door**: `nginx -c $(pwd)/poc/nginx.conf` — round-robins `:8000` across 8001/8002.
4. **Worker**: `cd poc/backend && rq worker streams`
   (**Windows only**: RQ's default worker forks with `os.fork()` and times out jobs via `SIGALRM`, neither of which exist on Windows. Run `python run_worker.py` instead — a small wrapper that uses `SimpleWorker` (no forking) with `TimerDeathPenalty` (thread-based timeout) so job timeouts work cross-platform.)
5. **Frontend**: `cd poc/frontend && npm run dev`, open http://localhost:5173 (already points at `:8000`).

## Try it

1. Send a message — status badge goes `connecting` → `live`, tokens stream in. Send a follow-up in the same thread and confirm the reply reflects the earlier turn (multi-turn memory via Postgres).
2. Check Postgres (`docker exec -it <container> psql -U postgres -d resumable_poc -c 'select * from messages;'`) — both user and model turns are persisted.
3. Click **Simulate disconnect** mid-stream — check the two uvicorn terminals: the reconnect may land on either instance, but still replays correctly from Redis.
4. Hard-refresh the browser tab mid-stream — the app reads `stream_id`/`last_id` from `localStorage` and reconnects, replaying everything generated so far and continuing live.
5. Open the app in a different browser (fresh `localStorage`, new session token) and try to POST to the same `thread_id` — expect a 403; threads are scoped to the session that created them.
6. Temporarily set an invalid `GEMINI_API_KEY`, send a message, and watch the `rq worker` logs — it retries up to 3 times with backoff (`status=retrying` in between, not `running`) before landing in RQ's `FailedJobRegistry` (check via `GET /streams/{id}/status`).
7. Kill the Redis container mid-stream (with AOF enabled) and restart it — buffered chunks are recovered from the AOF file instead of vanishing.
