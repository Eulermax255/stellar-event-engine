import crypto from "node:crypto";
import type { IncomingMessage, Server } from "node:http";
import type { Duplex } from "node:stream";
import type { StellarNetwork } from "../config/networks";
import type { EventStreamHub } from "./hub";

const WS_MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function encodeTextFrame(text: string): Buffer {
  const payload = Buffer.from(text, "utf8");
  const len = payload.length;
  if (len < 126) {
    const frame = Buffer.allocUnsafe(2 + len);
    frame[0] = 0x81; // FIN + text
    frame[1] = len;
    payload.copy(frame, 2);
    return frame;
  }
  if (len < 65536) {
    const frame = Buffer.allocUnsafe(4 + len);
    frame[0] = 0x81;
    frame[1] = 126;
    frame.writeUInt16BE(len, 2);
    payload.copy(frame, 4);
    return frame;
  }
  const frame = Buffer.allocUnsafe(10 + len);
  frame[0] = 0x81;
  frame[1] = 127;
  frame.writeBigUInt64BE(BigInt(len), 2);
  payload.copy(frame, 10);
  return frame;
}

function parseNetwork(raw: string | null): StellarNetwork | undefined {
  if (raw === "testnet" || raw === "mainnet" || raw === "futurenet") return raw;
  return undefined;
}

/**
 * Attach a lightweight RFC-6455 WebSocket upgrade handler at `/ws/events`
 * backed by `EventStreamHub` (zero external dependencies).
 */
export function attachWebSocketServer(server: Server, hub: EventStreamHub): void {
  server.on("upgrade", (req: IncomingMessage, socket: Duplex) => {
    const parsed = new URL(req.url ?? "/", "http://localhost");
    if (parsed.pathname !== "/ws/events") {
      return;
    }

    const key = req.headers["sec-websocket-key"];
    if (!key || typeof key !== "string") {
      socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
      socket.destroy();
      return;
    }

    const accept = crypto.createHash("sha1").update(`${key}${WS_MAGIC_GUID}`).digest("base64");

    socket.write(
      [
        "HTTP/1.1 101 Switching Protocols",
        "Upgrade: websocket",
        "Connection: Upgrade",
        `Sec-WebSocket-Accept: ${accept}`,
        "",
        "",
      ].join("\r\n"),
    );

    const network = parseNetwork(parsed.searchParams.get("network"));
    const contractId = parsed.searchParams.get("contractId") ?? undefined;
    const topicParam = parsed.searchParams.get("topic");
    const topicPattern = topicParam
      ? topicParam
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean)
      : undefined;

    socket.write(encodeTextFrame(JSON.stringify({ type: "connected" })));

    const unsubscribe = hub.subscribe(
      (event) => {
        if (!socket.destroyed) {
          socket.write(encodeTextFrame(JSON.stringify({ type: "soroban_event", event })));
        }
      },
      {
        network,
        filter: {
          contractIds: contractId ? [contractId] : undefined,
          topicPattern,
        },
      },
    );

    socket.on("data", (chunk: Buffer) => {
      const opcode = (chunk[0] ?? 0) & 0x0f;
      if (opcode === 0x08) {
        // close frame
        socket.end();
      } else if (opcode === 0x09) {
        // ping -> pong
        socket.write(Buffer.from([0x8a, 0x00]));
      }
    });

    socket.on("close", unsubscribe);
    socket.on("error", unsubscribe);
  });
}
