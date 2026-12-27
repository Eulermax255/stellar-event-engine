import { nativeToScVal } from "@stellar/stellar-sdk";
import { SqliteRepository } from "../db/sqlite";
import { RpcPool } from "../rpc/pool";
import { EventStreamHub } from "../stream/hub";
import { EventPoller } from "../worker/poller";

describe("EventPoller", () => {
  it("decodes ScVal events, updates cursor, matches subscriptions, and notifies hub", async () => {
    const repo = new SqliteRepository(":memory:");
    try {
      const sub = repo.createSubscription({
        name: "swap-hook",
        network: "testnet",
        filter: { topicPattern: ["swap", "**"] },
        sinkType: "webhook",
        sinkConfig: { url: "https://example.com/hook" },
      });

      const rpcPool = new RpcPool({
        testnet: ["https://mock.example"],
        mainnet: [],
        futurenet: [],
      });
      jest.spyOn(rpcPool, "execute").mockResolvedValue({
        latestLedger: 2000,
        cursor: "cursor-2000",
        events: [
          {
            id: "ev-1",
            type: "contract",
            ledger: 1999,
            ledgerClosedAt: "2026-12-27T00:00:00.000Z",
            contractId: { toString: () => "C123" },
            txHash: "tx-1",
            topic: [nativeToScVal("swap", { type: "symbol" })],
            value: nativeToScVal(42n, { type: "i128" }),
            inSuccessfulContractCall: true,
          },
          {
            id: "ev-2",
            type: "contract",
            ledger: 2000,
            ledgerClosedAt: "2026-12-27T00:00:05.000Z",
            contractId: { toString: () => "C123" },
            txHash: "tx-2",
            topic: [nativeToScVal("mint", { type: "symbol" })],
            value: nativeToScVal(10n, { type: "i128" }),
            inSuccessfulContractCall: true,
          },
        ],
      });

      const hub = new EventStreamHub();
      const streamed: string[] = [];
      hub.subscribe((ev) => streamed.push(ev.id), { network: "testnet" });

      const poller = new EventPoller(repo, rpcPool, hub, {
        intervalMs: 5000,
        historyLimit: 100,
      });
      const summary = await poller.runOnce();

      expect(summary.ingested).toBe(2);
      expect(summary.enqueued).toBe(1); // only "swap" matches sub
      expect(streamed).toEqual(["ev-1", "ev-2"]);
      expect(repo.getCursor("testnet")?.pagingToken).toBe("cursor-2000");

      const due = repo.listDueDeliveries();
      expect(due).toHaveLength(1);
      expect(due[0]?.subscriptionId).toBe(sub.id);
      expect(due[0]?.payload.data).toBe("42");
    } finally {
      repo.close();
    }
  });
});
