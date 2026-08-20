"""Postgres-backed conversation persistence.

A stream is ephemeral (Redis); a thread's message history is durable
(Postgres) so generation is a real multi-turn conversation, not a
one-shot completion per message.
"""
import os
import time

from sqlalchemy import Column, ForeignKey, Integer, String, Text, create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg://postgres:postgres@localhost:5433/resumable_poc",
)

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


class Thread(Base):
    __tablename__ = "threads"

    thread_id = Column(String, primary_key=True)
    session_token = Column(String, nullable=False)
    created_at = Column(String, nullable=False)


class Message(Base):
    __tablename__ = "messages"

    id = Column(Integer, primary_key=True, autoincrement=True)
    thread_id = Column(String, ForeignKey("threads.thread_id"), nullable=False)
    role = Column(String, nullable=False)  # "user" | "model"
    content = Column(Text, nullable=False)
    created_at = Column(String, nullable=False)


def init_db() -> None:
    Base.metadata.create_all(engine)


def get_or_create_thread(thread_id: str, session_token: str) -> Thread:
    """Returns the thread, creating it with the caller as owner if new.

    Raises PermissionError if the thread exists under a different owner.
    """
    with SessionLocal() as db:
        thread = db.get(Thread, thread_id)
        if thread is None:
            thread = Thread(
                thread_id=thread_id,
                session_token=session_token,
                created_at=str(time.time()),
            )
            db.add(thread)
            db.commit()
            return thread
        if thread.session_token != session_token:
            raise PermissionError("thread owned by a different session")
        return thread


def get_thread(thread_id: str) -> Thread | None:
    with SessionLocal() as db_session:
        return db_session.get(Thread, thread_id)


def add_message(thread_id: str, role: str, content: str) -> None:
    with SessionLocal() as db:
        db.add(
            Message(
                thread_id=thread_id,
                role=role,
                content=content,
                created_at=str(time.time()),
            )
        )
        db.commit()


def get_history(thread_id: str) -> list[dict]:
    with SessionLocal() as db:
        rows = (
            db.query(Message)
            .filter(Message.thread_id == thread_id)
            .order_by(Message.id.asc())
            .all()
        )
        return [{"role": row.role, "content": row.content} for row in rows]
