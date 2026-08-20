"""Windows-compatible entry point for the RQ worker.

RQ's default job-timeout mechanism relies on SIGALRM, which doesn't exist
on Windows, and the `rq worker` CLI has no flag to swap it out. This script
runs the same SimpleWorker (no os.fork, also unavailable on Windows) but
with TimerDeathPenalty, a thread-based timeout that works cross-platform.
"""
import os

from dotenv import load_dotenv

load_dotenv()

from redis import Redis
from rq.queue import Queue
from rq.timeouts import TimerDeathPenalty
from rq.worker import SimpleWorker

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


class WindowsWorker(SimpleWorker):
    death_penalty_class = TimerDeathPenalty


if __name__ == "__main__":
    conn = Redis.from_url(REDIS_URL)
    queue = Queue("streams", connection=conn)
    WindowsWorker([queue], connection=conn).work()
