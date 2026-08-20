import { ConnectionStatus } from "../hooks/useResumableStream";

const COLORS: Record<ConnectionStatus, string> = {
  idle: "#999",
  connecting: "#f0ad4e",
  live: "#5cb85c",
  reconnecting: "#f0ad4e",
  done: "#5bc0de",
  error: "#d9534f",
};

export function StatusBadge({ status }: { status: ConnectionStatus }) {
  return (
    <span
      style={{
        display: "inline-block",
        padding: "2px 10px",
        borderRadius: 12,
        fontSize: 12,
        color: "white",
        background: COLORS[status],
      }}
    >
      {status}
    </span>
  );
}
