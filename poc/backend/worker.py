"""RQ job that generates a reply and writes it to the stream's Redis Stream.

Runs in a separate worker process, decoupled from any SSE connection —
generation continues even if no client is currently attached.
"""
import os

from dotenv import load_dotenv

load_dotenv()

import db
from gemini_client import stream_reply
from redis_store import RedisStore

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
store = RedisStore(REDIS_URL)


def generate_reply(thread_id: str, stream_id: str, history: list[dict]) -> None:
    any_chunk_emitted = False
    accumulated = []
    try:
        store.set_status(stream_id, "running")
        for chunk in stream_reply(history):
            any_chunk_emitted = True
            accumulated.append(chunk)
            store.append_chunk(stream_id, chunk)
        store.append_done(stream_id)
        store.set_status(stream_id, "done")
        db.add_message(thread_id, "model", "".join(accumulated))
    except Exception as exc:
        if not any_chunk_emitted:
            # Nothing has been shown to any client yet — safe for RQ to
            # retry this job fresh. Mark "retrying" (not "running") so the
            # SSE watchdog's 30s silence check doesn't fire during RQ's
            # backoff interval and declare the stream falsely dead.
            store.set_status(stream_id, "retrying")
            raise
        # Some chunks already streamed — a retry would re-run generation
        # and append a second, overlapping reply into the same stream,
        # which is worse than a clean failure. Terminate the stream here
        # and swallow the exception so RQ does not retry.
        store.append_error(stream_id, str(exc))
        store.set_status(stream_id, "error")
