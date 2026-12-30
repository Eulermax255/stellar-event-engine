import { nativeToScVal, StrKey, xdr } from "@stellar/stellar-sdk";
import { SqliteRepository } from "../db/sqlite";
import { RpcPool } from "../rpc/pool";
import { EventBackfiller, extractEventsFromLedgerCloseMeta } from "../worker/backfill";

describe("EventBackfiller", () => {
  it("paginates Soroban RPC getEvents for historical backfill and enqueues matching sub", async () => {
    const repo = new SqliteRepository(":memory:");
    try {
      const sub = await repo.createSubscription({
        name: "backfill-sub",
        network: "testnet",
        filter: { topicPattern: ["transfer", "**"] },
        sinkType: "webhook",
        sinkConfig: { url: "https://example.com/hook" },
      });

      const rpcPool = new RpcPool({
        testnet: ["https://mock.example"],
        mainnet: [],
        futurenet: [],
      });
      jest.spyOn(rpcPool, "execute").mockResolvedValueOnce({
        latestLedger: 2000,
        oldestLedger: 1000,
        latestLedgerCloseTime: "0",
        oldestLedgerCloseTime: "0",
        cursor: "c-1",
        events: [
          {
            id: "ev-bf-1",
            type: "contract",
            ledger: 1500,
            ledgerClosedAt: "2026-12-30T00:00:00.000Z",
            contractId: { toString: () => "C123" },
            txHash: "tx-bf-1",
            topic: [
              nativeToScVal("transfer", { type: "symbol" }),
              nativeToScVal("G1", { type: "string" }),
              nativeToScVal("G2", { type: "string" }),
            ],
            value: nativeToScVal(100n, { type: "i128" }),
            inSuccessfulContractCall: true,
          },
        ],
      });

      const backfiller = new EventBackfiller(repo, rpcPool);
      const result = await backfiller.backfill({
        network: "testnet",
        startLedger: 1500,
        endLedger: 1505,
        subscriptionId: sub.id,
        source: "rpc",
      });

      expect(result).toEqual({
        source: "rpc",
        scanned: 1,
        ingested: 1,
        enqueued: 1,
        pages: 1,
      });
      expect(await repo.listEvents({ network: "testnet" })).toHaveLength(1);
      expect(await repo.listDueDeliveries()).toHaveLength(1);
    } finally {
      await repo.close();
    }
  });

  it("extracts Soroban events from LedgerCloseMeta XDR for archive backfill", async () => {
    const contractIdBytes = StrKey.decodeContract(
      "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM",
    );
    const contractEvent = new xdr.ContractEvent({
      ext: xdr.ExtensionPoint.v0(),
      contractId: new xdr.ContractId(contractIdBytes),
      type: xdr.ContractEventType.contract,
      body: xdr.ContractEventBody.v0(
        new xdr.ContractEventV0({
          topics: [nativeToScVal("mint", { type: "symbol" })],
          data: nativeToScVal(55n, { type: "i128" }),
        }),
      ),
    });

    const txMeta = xdr.TransactionMeta.v3(
      new xdr.TransactionMetaV3({
        ext: xdr.ExtensionPoint.v0(),
        txChangesBefore: [],
        operations: [],
        txChangesAfter: [],
        sorobanMeta: new xdr.SorobanTransactionMeta({
          ext: xdr.SorobanTransactionMetaExt.v0(),
          events: [contractEvent],
          returnValue: xdr.ScVal.scvVoid(),
          diagnosticEvents: [],
        }),
      }),
    );

    const txResultMeta = new xdr.TransactionResultMeta({
      result: new xdr.TransactionResultPair({
        transactionHash: Buffer.alloc(32, 7),
        result: new xdr.TransactionResult({
          feeCharged: xdr.Int64.fromString("100"),
          result: xdr.TransactionResultResult.txSuccess([]),
          ext: xdr.TransactionResultExt.v0(),
        }),
      }),
      feeProcessing: [],
      txApplyProcessing: txMeta,
    });

    const lcm = xdr.LedgerCloseMeta.v1(
      new xdr.LedgerCloseMetaV1({
        ext: xdr.LedgerCloseMetaExt.v0(),
        ledgerHeader: new xdr.LedgerHeaderHistoryEntry({
          hash: Buffer.alloc(32, 1),
          header: new xdr.LedgerHeader({
            ledgerVersion: 21,
            previousLedgerHash: Buffer.alloc(32, 2),
            scpValue: new xdr.StellarValue({
              txSetHash: Buffer.alloc(32, 3),
              closeTime: xdr.Uint64.fromString("1700000000"),
              upgrades: [],
              ext: xdr.StellarValueExt.stellarValueBasic(),
            }),
            txSetResultHash: Buffer.alloc(32, 4),
            bucketListHash: Buffer.alloc(32, 5),
            ledgerSeq: 4242,
            totalCoins: xdr.Int64.fromString("1000000000"),
            feePool: xdr.Int64.fromString("0"),
            inflationSeq: 0,
            idPool: xdr.Uint64.fromString("0"),
            baseFee: 100,
            baseReserve: 5000000,
            maxTxSetSize: 100,
            skipList: [
              Buffer.alloc(32, 0),
              Buffer.alloc(32, 0),
              Buffer.alloc(32, 0),
              Buffer.alloc(32, 0),
            ],
            ext: xdr.LedgerHeaderExt.v0(),
          }),
          ext: xdr.LedgerHeaderHistoryEntryExt.v0(),
        }),
        txSet: xdr.GeneralizedTransactionSet.v1TxSet(
          new xdr.TransactionSetV1({
            previousLedgerHash: Buffer.alloc(32, 2),
            phases: [],
          }),
        ),
        txProcessing: [txResultMeta],
        upgradesProcessing: [],
        scpInfo: [],
        totalByteSizeOfLiveSorobanState: xdr.Uint64.fromString("0"),
        evictedKeys: [],
        unused: [],
      }),
    );

    const extracted = extractEventsFromLedgerCloseMeta(lcm.toXDR("base64"), "mainnet");
    expect(extracted).toHaveLength(1);
    expect(extracted[0]?.ledger).toBe(4242);
    expect(extracted[0]?.contractId).toBe(
      "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM",
    );
    expect(extracted[0]?.topics).toEqual(["mint"]);
    expect(extracted[0]?.data).toBe("55");

    const repo = new SqliteRepository(":memory:");
    try {
      const rpcPool = new RpcPool({ testnet: [], mainnet: [], futurenet: [] });
      const backfiller = new EventBackfiller(repo, rpcPool, {
        archiveFetcher: async () => lcm.toXDR("base64"),
      });
      const res = await backfiller.backfill({
        network: "mainnet",
        startLedger: 4242,
        endLedger: 4242,
        source: "archive",
      });
      expect(res.ingested).toBe(1);
      expect(res.scanned).toBe(1);
    } finally {
      await repo.close();
    }
  });
});
