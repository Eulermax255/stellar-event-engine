import crypto from "node:crypto";
import type { IncomingMessage, Server } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, WebSocketServer } from "ws";
import type { StellarNetwork } from "../config/networks";
import type { EventStreamHub } from "./hub";

const MAX_WS_BUFFERED_BYTES = 1_048_576;
const HEARTBEAT_INTERVAL_MS = 30_000;

function parseNetwork(raw: string | null): StellarNetwork | undefined {
  if (raw === "testnet" || raw === "mainnet" || raw === "futurenet") return raw;
  return undefined;
}

function safeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

export interface WebSocketServerOptions {
  apiKey?: string;
}

/**
 * Attach a production-grade `ws` WebSocket server at `/ws/events`
 * backed by `EventStreamHub` with optional API-key auth, backpressure guard, and heartbeat.
 */
export function attachWebSocketServer(
  server: Server,
  hub: EventStreamHub,
  options: WebSocketServerOptions = {},
): WebSocketServer {
  const wss = new WebSocketServer({ noServer: true });
  const aliveSockets = new WeakMap<WebSocket, boolean>();

  const heartbeat = setInterval(() => {
    for (const client of wss.clients) {
      if (aliveSockets.get(client) === false) {
        client.terminate();
        continue;
      }
      aliveSockets.set(client, false);
      client.ping();
    }
  }, HEARTBEAT_INTERVAL_MS);
  heartbeat.unref?.();

  wss.on("close", () => {
    clearInterval(heartbeat);
  });

  server.on("close", () => {
    wss.close();
  });

  server.on("upgrade", (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    const parsed = new URL(req.url ?? "/", "http://localhost");
    if (parsed.pathname !== "/ws/events") {
      return;
    }

    if (options.apiKey) {
      const headerVal = req.headers["x-api-key"];
      const headerKey = typeof headerVal === "string" ? headerVal : "";
      const queryKey = parsed.searchParams.get("apiKey") ?? "";
      const provided = headerKey || queryKey;
      if (!provided || !safeEqual(provided, options.apiKey)) {
        socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
        socket.destroy();
        return;
      }
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      aliveSockets.set(ws, true);
      ws.on("pong", () => {
        aliveSockets.set(ws, true);
      });

      const network = parseNetwork(parsed.searchParams.get("network"));
      const contractId = parsed.searchParams.get("contractId") ?? undefined;
      const topicParam = parsed.searchParams.get("topic");
      const topicPattern = topicParam
        ? topicParam
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean)
        : undefined;

      ws.send(JSON.stringify({ type: "connected" }));

      const unsubscribe = hub.subscribe(
        (event) => {
          if (ws.readyState !== WebSocket.OPEN) return;
          if (ws.bufferedAmount > MAX_WS_BUFFERED_BYTES) return;
          ws.send(JSON.stringify({ type: "soroban_event", event }));
        },
        {
          network,
          filter: {
            contractIds: contractId ? [contractId] : undefined,
            topicPattern,
          },
        },
      );

      ws.on("close", unsubscribe);
      ws.on("error", unsubscribe);
    });
  });

  return wss;
}
