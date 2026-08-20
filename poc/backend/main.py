import os
import time
import uuid

from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from redis import Redis
from rq import Queue, Retry
from rq.registry import FailedJobRegistry
from sse_starlette.sse import EventSourceResponse

import db
from redis_store import DONE_MARKER, ERROR_PREFIX, RedisStore, WATCHDOG_TIMEOUT_SECONDS

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

store = RedisStore(REDIS_URL)
redis_conn = Redis.from_url(REDIS_URL)
queue = Queue("streams", connection=redis_conn)


@app.on_event("startup")
def on_startup():
    db.init_db()


class SendMessageRequest(BaseModel):
    message: str


@app.post("/threads/{thread_id}/messages")
def send_message(
    thread_id: str,
    body: SendMessageRequest,
    x_session_token: str = Header(...),
):
    try:
        db.get_or_create_thread(thread_id, x_session_token)
    except PermissionError:
        raise HTTPException(status_code=403, detail="thread owned by a different session")

    db.add_message(thread_id, "user", body.message)
    history = db.get_history(thread_id)

    stream_id = str(uuid.uuid4())
    store.create_stream(stream_id, thread_id)
    queue.enqueue(
        "worker.generate_reply",
        thread_id,
        stream_id,
        history,
        job_timeout=120,
        retry=Retry(max=3, interval=[10, 30, 60]),
    )
    return {"thread_id": thread_id, "stream_id": stream_id}


@app.get("/streams/{stream_id}/status")
def stream_status(stream_id: str):
    status = store.get_status(stream_id)
    failed_registry = FailedJobRegistry(queue=queue)
    return {
        "status": status,
        "failed_job_count": failed_registry.count,
    }


@app.get("/streams/{stream_id}")
async def stream(
    stream_id: str,
    request: Request,
    last_id: str = "0",
    session_token: str | None = None,
):
    header_last_id = request.headers.get("last-event-id")
    start_id = header_last_id or last_id

    thread_id = store.get_thread_id(stream_id)
    if thread_id is None:
        raise HTTPException(status_code=404, detail="unknown stream")

    thread = db.get_thread(thread_id)
    if thread is None or session_token != thread.session_token:
        raise HTTPException(status_code=403, detail="not the owner of this stream")

    async def event_generator():
        current_id = start_id
        last_activity = time.monotonic()

        while True:
            if await request.is_disconnected():
                break

            entries = store.read(stream_id, current_id, block_ms=5000)

            if not entries:
                status = store.get_status(stream_id)
                if status == "running" and (
                    time.monotonic() - last_activity > WATCHDOG_TIMEOUT_SECONDS
                ):
                    if store.claim_watchdog_error(stream_id):
                        store.append_error(stream_id, "worker_timeout")
                        store.set_status(stream_id, "error")
                    continue
                yield {"event": "ping", "data": ""}
                continue

            for entry_id, fields in entries:
                current_id = entry_id
                last_activity = time.monotonic()
                data = fields["data"]

                if data == DONE_MARKER:
                    yield {"id": entry_id, "event": "done", "data": ""}
                    return
                if data.startswith(ERROR_PREFIX):
                    yield {
                        "id": entry_id,
                        "event": "error",
                        "data": data[len(ERROR_PREFIX):],
                    }
                    return
                yield {"id": entry_id, "event": "message", "data": data}

    return EventSourceResponse(event_generator())
