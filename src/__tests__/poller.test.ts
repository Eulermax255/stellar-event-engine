import { nativeToScVal } from "@stellar/stellar-sdk";
import { SqliteRepository } from "../db/sqlite";
import { buildRpcEventFilters, isExpiredCursorError } from "../matcher/rpcFilter";
import { RpcPool } from "../rpc/pool";
import { EventStreamHub } from "../stream/hub";
import { EventPoller } from "../worker/poller";

describe("EventPoller & RPC filter pushdown", () => {
  it("compiles subscription filters into Soroban RPC EventFilters", () => {
    const sub = {
      id: "sub-1",
      name: "swap-hook",
      network: "testnet" as const,
      filter: {
        eventType: "contract" as const,
        contractIds: ["CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM"],
        topicPattern: ["swap", "*"],
      },
      sinkType: "webhook" as const,
      sinkConfig: { url: "https://example.com" },
      enabled: true,
      createdAt: "",
      updatedAt: "",
    };

    const filters = buildRpcEventFilters([sub], false);
    expect(filters).toHaveLength(1);
    expect(filters[0]?.type).toBe("contract");
    expect(filters[0]?.contractIds).toEqual([
      "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM",
    ]);
    expect(filters[0]?.topics?.[0]?.[0]).toBe(
      nativeToScVal("swap", { type: "symbol" }).toXDR("base64"),
    );
    expect(filters[0]?.topics?.[0]?.[1]).toBe("*");

    // Unfiltered stream subscriber forces empty RPC filter list
    expect(buildRpcEventFilters([sub], true)).toEqual([]);
  });

  it("decodes ScVal events, paginates backlog, updates cursor, and notifies hub", async () => {
    const repo = new SqliteRepository(":memory:");
    try {
      const sub = await repo.createSubscription({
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

      // Page 1 returns 2 events (limit=2 -> triggers page 2), Page 2 returns 1 event (< limit -> stops)
      jest
        .spyOn(rpcPool, "execute")
        .mockResolvedValueOnce({
          latestLedger: 2000,
          oldestLedger: 1000,
          latestLedgerCloseTime: "0",
          oldestLedgerCloseTime: "0",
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
        })
        .mockResolvedValueOnce({
          latestLedger: 2001,
          oldestLedger: 1000,
          latestLedgerCloseTime: "0",
          oldestLedgerCloseTime: "0",
          cursor: "cursor-2001",
          events: [
            {
              id: "ev-3",
              type: "contract",
              ledger: 2001,
              ledgerClosedAt: "2026-12-27T00:00:10.000Z",
              contractId: { toString: () => "C123" },
              txHash: "tx-3",
              topic: [nativeToScVal("swap", { type: "symbol" })],
              value: nativeToScVal(99n, { type: "i128" }),
              inSuccessfulContractCall: true,
            },
          ],
        });

      const hub = new EventStreamHub();
      const streamed: string[] = [];
      hub.subscribe((ev) => streamed.push(ev.id), { network: "testnet" });

      const poller = new EventPoller(repo, rpcPool, hub, {
        intervalMs: 5000,
        maxEventsPerPoll: 2,
        maxPagesPerPoll: 5,
        historyLimit: 100,
      });
      const summary = await poller.runOnce();

      expect(summary.pages).toBe(2);
      expect(summary.ingested).toBe(3);
      expect(summary.enqueued).toBe(2); // two "swap" events match sub
      expect(streamed).toEqual(["ev-1", "ev-2", "ev-3"]);
      expect((await repo.getCursor("testnet"))?.pagingToken).toBe("cursor-2001");

      const due = await repo.listDueDeliveries();
      expect(due).toHaveLength(2);
      expect(due[0]?.subscriptionId).toBe(sub.id);
      expect(due[0]?.payload.data).toBe("42");
    } finally {
      await repo.close();
    }
  });

  it("recovers gracefully when stored cursor is outside RPC retention window", async () => {
    const repo = new SqliteRepository(":memory:");
    try {
      await repo.createSubscription({
        name: "any-hook",
        network: "testnet",
        filter: {},
        sinkType: "webhook",
        sinkConfig: { url: "https://example.com/hook" },
      });
      await repo.setCursor("testnet", 100, "expired-cursor");

      const rpcPool = new RpcPool({
        testnet: ["https://mock.example"],
        mainnet: [],
        futurenet: [],
      });

      const executeSpy = jest
        .spyOn(rpcPool, "execute")
        .mockRejectedValueOnce(new Error("startLedger must be within the ledger range"))
        .mockResolvedValueOnce(5000) // getLatestLedger
        .mockResolvedValueOnce({
          latestLedger: 5000,
          oldestLedger: 4000,
          latestLedgerCloseTime: "0",
          oldestLedgerCloseTime: "0",
          cursor: "cursor-5000",
          events: [],
        });

      const onCursorReset = jest.fn();
      const poller = new EventPoller(repo, rpcPool, new EventStreamHub(), {
        intervalMs: 5000,
        onCursorReset,
      });

      const summary = await poller.runOnce();
      expect(summary.errors).toEqual([]);
      expect(summary.cursorResets).toBe(1);
      expect(onCursorReset).toHaveBeenCalledWith("testnet");
      expect(executeSpy).toHaveBeenCalledTimes(3);
      expect((await repo.getCursor("testnet"))?.lastLedger).toBe(5000);
      expect(isExpiredCursorError(new Error("cursor not found"))).toBe(true);
    } finally {
      await repo.close();
    }
  });
});
