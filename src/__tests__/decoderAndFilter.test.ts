import { nativeToScVal } from "@stellar/stellar-sdk";
import type { NormalizedEvent } from "../db/types";
import { decodeScVal, toJsonSafe } from "../decoder/scval";
import { matchesEventFilter, matchTopicPattern } from "../matcher/filter";

describe("ScVal decoder & toJsonSafe", () => {
  it("converts bigints, bytes, maps, and sets to JSON-safe structures", () => {
    const out = toJsonSafe({
      amount: 1234567890123456789n,
      raw: Uint8Array.from([1, 2, 3]),
      meta: new Map([["key", 42n]]),
      tags: new Set(["a", "b"]),
    });
    expect(out).toEqual({
      amount: "1234567890123456789",
      raw: Buffer.from([1, 2, 3]).toString("base64"),
      meta: { key: "42" },
      tags: ["a", "b"],
    });
  });

  it("decodes Soroban ScVal symbol and i128", () => {
    expect(decodeScVal(nativeToScVal("transfer", { type: "symbol" }))).toBe("transfer");
    expect(decodeScVal(nativeToScVal(5000n, { type: "i128" }))).toBe("5000");
  });
});

describe("topic wildcard matching & filter", () => {
  it("matches exact, single-wildcard (*), and trailing-wildcard (**)", () => {
    expect(matchTopicPattern(["transfer", "G1", "G2"], ["transfer", "*", "G2"])).toBe(true);
    expect(matchTopicPattern(["transfer", "G1", "G2"], ["transfer", "**"])).toBe(true);
    expect(matchTopicPattern(["swap", "G1"], ["transfer", "**"])).toBe(false);
    expect(matchTopicPattern(["transfer", "G1"], ["transfer", "*", "*"])).toBe(false);
  });

  it("filters events by type, contractId, and topic pattern", () => {
    const event: NormalizedEvent = {
      id: "e-1",
      network: "testnet",
      ledger: 100,
      ledgerClosedAt: "2026-12-27T00:00:00.000Z",
      type: "contract",
      contractId: "C123",
      txHash: "abc",
      topics: ["transfer", "from", "to"],
      topicsXdr: [],
      data: "1000",
      dataXdr: "",
      inSuccessfulContractCall: true,
    };

    expect(
      matchesEventFilter(event, {
        eventType: "contract",
        contractIds: ["C123"],
        topicPattern: ["transfer", "**"],
      }),
    ).toBe(true);
    expect(matchesEventFilter(event, { contractIds: ["C999"] })).toBe(false);
    expect(matchesEventFilter(event, { eventType: "system" })).toBe(false);
  });
});
