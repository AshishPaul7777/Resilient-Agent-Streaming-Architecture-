"""Redis-backed storage for resumable streams.

Each stream is a single Redis Stream (XADD/XREAD) that serves as both the
durable replay buffer and the live tail — there is no separate pub/sub
channel, which removes the race where a chunk lands between a client's
buffer read and its subscribe call.
"""
import time

import redis

META_TTL_SECONDS = 60 * 60  # 1 hour
WATCHDOG_TIMEOUT_SECONDS = 30

DONE_MARKER = "__DONE__"
ERROR_PREFIX = "__ERROR__:"


def events_key(stream_id: str) -> str:
    return f"stream:{stream_id}:events"


def meta_key(stream_id: str) -> str:
    return f"stream:{stream_id}:meta"


class RedisStore:
    def __init__(self, redis_url: str):
        self.client = redis.from_url(redis_url, decode_responses=True)

    # -- meta / status -----------------------------------------------------

    def create_stream(self, stream_id: str, thread_id: str) -> None:
        key = meta_key(stream_id)
        self.client.hset(
            key,
            mapping={
                "thread_id": thread_id,
                "status": "queued",
                "created_at": str(time.time()),
            },
        )
        self.client.expire(key, META_TTL_SECONDS)

    def set_status(self, stream_id: str, status: str) -> None:
        key = meta_key(stream_id)
        self.client.hset(key, "status", status)
        self.client.expire(key, META_TTL_SECONDS)

    def get_status(self, stream_id: str) -> str | None:
        return self.client.hget(meta_key(stream_id), "status")

    def get_thread_id(self, stream_id: str) -> str | None:
        return self.client.hget(meta_key(stream_id), "thread_id")

    # -- stream events ------------------------------------------------------

    def append_chunk(self, stream_id: str, text: str) -> str:
        return self.client.xadd(events_key(stream_id), {"data": text})

    def append_done(self, stream_id: str) -> str:
        return self.client.xadd(events_key(stream_id), {"data": DONE_MARKER})

    def append_error(self, stream_id: str, message: str) -> str:
        return self.client.xadd(events_key(stream_id), {"data": f"{ERROR_PREFIX}{message}"})

    def claim_watchdog_error(self, stream_id: str) -> bool:
        """Atomically claims the right to declare this stream timed out.

        Only the first caller across all connected clients gets True, so the
        error is persisted to Redis exactly once instead of every reconnect
        independently re-running the same timeout wait.
        """
        lock_key = f"stream:{stream_id}:watchdog_fired"
        return bool(self.client.set(lock_key, "1", nx=True, ex=META_TTL_SECONDS))

    def read(self, stream_id: str, last_id: str, block_ms: int):
        """Replay-and-tail in one call: returns entries after last_id,
        blocking up to block_ms if none exist yet."""
        result = self.client.xread(
            {events_key(stream_id): last_id}, count=100, block=block_ms
        )
        if not result:
            return []
        _, entries = result[0]
        return entries
