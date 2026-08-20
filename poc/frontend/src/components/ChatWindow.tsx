import { useState } from "react";
import { getOrCreateThreadId, useResumableStream } from "../hooks/useResumableStream";
import { StatusBadge } from "./StatusBadge";

export function ChatWindow() {
  const [input, setInput] = useState("");
  const [threadId] = useState(getOrCreateThreadId);
  const { transcript, status, errorMessage, sendMessage, simulateDisconnect } =
    useResumableStream(threadId);

  const busy = status === "connecting" || status === "reconnecting";

  return (
    <div style={{ maxWidth: 640, margin: "40px auto", fontFamily: "sans-serif" }}>
      <h2>Resumable Streaming POC</h2>
      <div style={{ marginBottom: 12 }}>
        <StatusBadge status={status} />
        {errorMessage && (
          <span style={{ marginLeft: 8, color: "#d9534f" }}>{errorMessage}</span>
        )}
      </div>
      <div
        style={{
          height: 300,
          overflowY: "auto",
          border: "1px solid #ddd",
          borderRadius: 8,
          padding: 16,
          whiteSpace: "pre-wrap",
          marginBottom: 12,
        }}
      >
        {transcript || <span style={{ color: "#aaa" }}>No message yet.</span>}
      </div>
      <div style={{ display: "flex", gap: 8 }}>
        <input
          style={{ flex: 1, padding: 8 }}
          value={input}
          onChange={(e) => setInput(e.target.value)}
          placeholder="Ask Gemini something..."
          onKeyDown={(e) => {
            if (e.key === "Enter" && input.trim()) {
              sendMessage(input.trim());
            }
          }}
        />
        <button
          disabled={busy || !input.trim()}
          onClick={() => sendMessage(input.trim())}
        >
          Send
        </button>
        <button disabled={status !== "live"} onClick={simulateDisconnect}>
          Simulate disconnect
        </button>
      </div>
    </div>
  );
}
