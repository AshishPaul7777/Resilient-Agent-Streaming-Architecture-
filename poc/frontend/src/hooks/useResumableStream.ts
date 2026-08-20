import { useCallback, useEffect, useRef, useState } from "react";

const API_BASE = "http://localhost:8000";

export type ConnectionStatus =
  | "idle"
  | "connecting"
  | "live"
  | "reconnecting"
  | "done"
  | "error";

type StoredStream = { streamId: string; lastId: string };

function storageKey(threadId: string) {
  return `resumable-stream:${threadId}`;
}

function loadStored(threadId: string): StoredStream | null {
  const raw = localStorage.getItem(storageKey(threadId));
  return raw ? JSON.parse(raw) : null;
}

function saveStored(threadId: string, value: StoredStream) {
  localStorage.setItem(storageKey(threadId), JSON.stringify(value));
}

function clearStored(threadId: string) {
  localStorage.removeItem(storageKey(threadId));
}

const SESSION_TOKEN_KEY = "resumable-session-token";

function getSessionToken(): string {
  let token = localStorage.getItem(SESSION_TOKEN_KEY);
  if (!token) {
    token = crypto.randomUUID();
    localStorage.setItem(SESSION_TOKEN_KEY, token);
  }
  return token;
}

const THREAD_ID_KEY = "resumable-thread-id";

/**
 * A hardcoded shared thread_id would cause every browser/session to fight
 * over ownership of the same thread (403s whenever localStorage is cleared
 * or a different browser is used) — each browser gets its own thread here
 * instead, persisted so refreshes keep talking to the same conversation.
 */
export function getOrCreateThreadId(): string {
  let threadId = localStorage.getItem(THREAD_ID_KEY);
  if (!threadId) {
    threadId = crypto.randomUUID();
    localStorage.setItem(THREAD_ID_KEY, threadId);
  }
  return threadId;
}

export function useResumableStream(threadId: string) {
  const [transcript, setTranscript] = useState("");
  const [status, setStatus] = useState<ConnectionStatus>("idle");
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const esRef = useRef<EventSource | null>(null);
  const lastIdRef = useRef<string>("0");
  const streamIdRef = useRef<string | null>(null);

  const closeConnection = useCallback(() => {
    esRef.current?.close();
    esRef.current = null;
  }, []);

  const openConnection = useCallback(
    (streamId: string, lastId: string) => {
      closeConnection();
      setStatus((prev) => (prev === "idle" ? "connecting" : "reconnecting"));

      const params = new URLSearchParams({
        last_id: lastId,
        session_token: getSessionToken(),
      });
      const url = `${API_BASE}/streams/${streamId}?${params}`;
      const es = new EventSource(url);
      esRef.current = es;

      es.addEventListener("open", () => setStatus("live"));

      es.addEventListener("message", (evt) => {
        lastIdRef.current = evt.lastEventId;
        saveStored(threadId, { streamId, lastId: evt.lastEventId });
        setTranscript((prev) => prev + evt.data);
        setStatus("live");
      });

      es.addEventListener("done", () => {
        setStatus("done");
        clearStored(threadId);
        closeConnection();
      });

      es.addEventListener("error", (evt: any) => {
        if (evt.data) {
          setErrorMessage(evt.data);
          setStatus("error");
          clearStored(threadId);
          closeConnection();
          return;
        }
        // Transport-level drop — browser will auto-retry with Last-Event-ID.
        setStatus("reconnecting");
      });
    },
    [threadId, closeConnection]
  );

  // Resume an in-flight stream after a hard reload.
  useEffect(() => {
    const stored = loadStored(threadId);
    if (stored) {
      streamIdRef.current = stored.streamId;
      lastIdRef.current = stored.lastId;
      openConnection(stored.streamId, stored.lastId);
    }
    return closeConnection;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const sendMessage = useCallback(
    async (message: string) => {
      setTranscript("");
      setErrorMessage(null);
      setStatus("connecting");

      const res = await fetch(`${API_BASE}/threads/${threadId}/messages`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Session-Token": getSessionToken(),
        },
        body: JSON.stringify({ message }),
      });
      if (!res.ok) {
        setErrorMessage(`Send failed: ${res.status}`);
        setStatus("error");
        return;
      }
      const { stream_id } = await res.json();

      streamIdRef.current = stream_id;
      lastIdRef.current = "0";
      saveStored(threadId, { streamId: stream_id, lastId: "0" });
      openConnection(stream_id, "0");
    },
    [threadId, openConnection]
  );

  const simulateDisconnect = useCallback(() => {
    closeConnection();
    setStatus("reconnecting");
    setTimeout(() => {
      if (streamIdRef.current) {
        openConnection(streamIdRef.current, lastIdRef.current);
      }
    }, 2000);
  }, [closeConnection, openConnection]);

  return { transcript, status, errorMessage, sendMessage, simulateDisconnect };
}
