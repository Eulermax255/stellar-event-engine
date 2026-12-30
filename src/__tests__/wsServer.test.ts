import http from "node:http";
import { WebSocket } from "ws";
import { EventStreamHub } from "../stream/hub";
import { attachWebSocketServer } from "../stream/wsServer";

describe("WebSocket /ws/events server", () => {
  it("enforces API key when configured and streams matching events", async () => {
    const server = http.createServer();
    const hub = new EventStreamHub();
    const wss = attachWebSocketServer(server, hub, { apiKey: "ws-secret" });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    const port = typeof addr === "object" && addr ? addr.port : 0;

    try {
      // Unauthorized connection is rejected
      await expect(
        new Promise<void>((resolve, reject) => {
          const badWs = new WebSocket(`ws://127.0.0.1:${port}/ws/events`);
          badWs.once("open", () => resolve());
          badWs.once("error", reject);
        }),
      ).rejects.toThrow();

      // Authorized connection receives connected + published event
      const received = await new Promise<unknown[]>((resolve, reject) => {
        const msgs: unknown[] = [];
        const ws = new WebSocket(
          `ws://127.0.0.1:${port}/ws/events?network=testnet&apiKey=ws-secret`,
        );
        ws.once("error", reject);
        ws.on("message", (data) => {
          msgs.push(JSON.parse(data.toString()));
          if (msgs.length === 1) {
            hub.publish({
              id: "ws-ev-1",
              network: "testnet",
              ledger: 100,
              ledgerClosedAt: "2026-12-30T00:00:00.000Z",
              type: "contract",
              contractId: "C123",
              txHash: "tx-ws",
              topics: ["swap"],
              topicsXdr: [],
              data: "10",
              dataXdr: "",
              inSuccessfulContractCall: true,
            });
          } else if (msgs.length === 2) {
            ws.close();
            resolve(msgs);
          }
        });
      });

      expect(received).toHaveLength(2);
      expect(received[0]).toEqual({ type: "connected" });
      expect((received[1] as { type: string; event: { id: string } }).event.id).toBe("ws-ev-1");
    } finally {
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
