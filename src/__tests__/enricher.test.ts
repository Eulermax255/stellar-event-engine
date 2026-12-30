import { contract, nativeToScVal, xdr } from "@stellar/stellar-sdk";
import type { NormalizedEvent } from "../db/types";
import { ContractSpecCache, decodeSep41Event, EventEnricher } from "../decoder/enricher";
import { RpcPool } from "../rpc/pool";

describe("EventEnricher & SEP-41 / SAC decoding", () => {
  it("decodes SAC transfer with SEP-11 asset and CAP-67 muxed data", () => {
    const enriched = decodeSep41Event(
      ["transfer", "GFROM", "GTO", "USDC:GBBD47IF6LWK7P7MDEVSCWR7DPUWV3NY3DTQEVFL4NAT4AQH3ZLLFLA5"],
      { amount: "1000000", to_muxed_id: "42" },
    );

    expect(enriched).toEqual({
      standard: "sep41",
      eventName: "transfer",
      asset: {
        raw: "USDC:GBBD47IF6LWK7P7MDEVSCWR7DPUWV3NY3DTQEVFL4NAT4AQH3ZLLFLA5",
        code: "USDC",
        issuer: "GBBD47IF6LWK7P7MDEVSCWR7DPUWV3NY3DTQEVFL4NAT4AQH3ZLLFLA5",
      },
      fields: {
        from: "GFROM",
        to: "GTO",
        amount: "1000000",
        to_muxed_id: "42",
        toMuxedId: "42",
      },
    });
  });

  it("decodes native XLM mint and approve events", () => {
    const mint = decodeSep41Event(["mint", "GADMIN", "GTO", "native"], "500");
    expect(mint?.asset).toEqual({ raw: "native", code: "XLM", issuer: null });
    expect(mint?.fields).toEqual({ admin: "GADMIN", to: "GTO", amount: "500" });

    const approve = decodeSep41Event(["approve", "GFROM", "GSPENDER", "native"], ["250", 90000]);
    expect(approve?.eventName).toBe("approve");
    expect(approve?.fields).toEqual({
      from: "GFROM",
      spender: "GSPENDER",
      amount: "250",
      expirationLedger: 90000,
    });
  });

  it("enriches custom contract events using ContractSpecCache and caches negative lookups", async () => {
    const rpcPool = new RpcPool({ testnet: ["https://mock.example"], mainnet: [], futurenet: [] });

    const specEntry = xdr.ScSpecEntry.scSpecEntryEventV0(
      new xdr.ScSpecEventV0({
        doc: "",
        lib: "",
        name: "order_filled",
        prefixTopics: ["order_filled"],
        params: [
          new xdr.ScSpecEventParamV0({
            doc: "",
            name: "order_id",
            type: xdr.ScSpecTypeDef.scSpecTypeU64(),
            location: xdr.ScSpecEventParamLocationV0.scSpecEventParamLocationTopicList,
          }),
          new xdr.ScSpecEventParamV0({
            doc: "",
            name: "amount",
            type: xdr.ScSpecTypeDef.scSpecTypeI128(),
            location: xdr.ScSpecEventParamLocationV0.scSpecEventParamLocationData,
          }),
        ],
        dataFormat: xdr.ScSpecEventDataFormat.scSpecEventDataFormatSingleValue,
      }),
    );
    const mockSpec = new contract.Spec([specEntry]);

    const spy = jest.spyOn(rpcPool, "execute").mockRejectedValue(new Error("no wasm"));
    const cache = new ContractSpecCache(rpcPool);
    // Negative lookup is cached so second call doesn't hit RPC again
    expect(await cache.getSpec("testnet", "CMISSING")).toBeNull();
    expect(await cache.getSpec("testnet", "CMISSING")).toBeNull();
    expect(spy).toHaveBeenCalledTimes(1);

    // Inject spec directly for custom contract decoding test
    jest.spyOn(cache, "getSpec").mockResolvedValue(mockSpec);
    const enricher = new EventEnricher(rpcPool, { specCache: cache });

    const event: NormalizedEvent = {
      id: "ev-custom",
      network: "testnet",
      ledger: 123,
      ledgerClosedAt: "2026-12-30T00:00:00.000Z",
      type: "contract",
      contractId: "C123",
      txHash: "tx-1",
      topics: ["order_filled", "77"],
      topicsXdr: [
        nativeToScVal("order_filled", { type: "symbol" }).toXDR("base64"),
        nativeToScVal(77n, { type: "u64" }).toXDR("base64"),
      ],
      data: "1000",
      dataXdr: nativeToScVal(1000n, { type: "i128" }).toXDR("base64"),
      inSuccessfulContractCall: true,
    };

    const enriched = await enricher.enrich(event);
    expect(enriched).toEqual({
      standard: "contract_spec",
      eventName: "order_filled",
      fields: {
        order_id: "77",
        amount: "1000",
      },
    });
  });
});
