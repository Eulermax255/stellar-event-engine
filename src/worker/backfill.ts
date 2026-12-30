import { StrKey, xdr, type rpc } from "@stellar/stellar-sdk";
import type { StellarNetwork } from "../config/networks";
import type { EventEngineRepository, NormalizedEvent, SorobanEventType } from "../db/types";
import type { EventEnricher } from "../decoder/enricher";
import { decodeScVal } from "../decoder/scval";
import { matchesEventFilter } from "../matcher/filter";
import { buildRpcEventFilters } from "../matcher/rpcFilter";
import type { RpcPool } from "../rpc/pool";
import { assertSafeWebhookUrl } from "../security/ssrf";
import { normalizeRpcEvent } from "./poller";

export type BackfillSource = "rpc" | "archive";

export interface BackfillRequest {
  network: StellarNetwork;
  startLedger: number;
  endLedger: number;
  subscriptionId?: string;
  contractIds?: string[];
  source?: BackfillSource;
  limit?: number;
}

export interface BackfillResult {
  source: BackfillSource;
  scanned: number;
  ingested: number;
  enqueued: number;
  pages: number;
}

export type LedgerArchiveFetcher = (
  network: StellarNetwork,
  ledger: number,
) => Promise<string | null>;

function mapContractEventType(rawType: xdr.ContractEventType): SorobanEventType {
  const name = rawType.name;
  if (name === "system") return "system";
  if (name === "diagnostic") return "diagnostic";
  return "contract";
}

function callOrGet<T>(obj: unknown, key: string): T {
  const rec = obj as Record<string, unknown>;
  const prop = rec[key];
  return (typeof prop === "function" ? prop.call(obj) : prop) as T;
}

function unwrapBytes(raw: unknown): Uint8Array | Buffer | null {
  if (!raw) return null;
  if (raw instanceof Uint8Array || Buffer.isBuffer(raw)) return raw;
  if (typeof raw === "object" && "value" in raw) {
    const inner = (raw as { value: unknown }).value;
    if (inner instanceof Uint8Array || Buffer.isBuffer(inner)) return inner;
  }
  return null;
}

function extractTxEvents(txMeta: xdr.TransactionMeta): xdr.ContractEvent[] {
  const v3 = callOrGet<unknown>(txMeta, "v3");
  if (v3) {
    const soroban = callOrGet<unknown>(v3, "sorobanMeta");
    return soroban ? callOrGet<xdr.ContractEvent[]>(soroban, "events") : [];
  }
  const v4 = callOrGet<unknown>(txMeta, "v4");
  if (v4) {
    const collected: xdr.ContractEvent[] = [];
    const txEvents = callOrGet<Array<unknown> | undefined>(v4, "events");
    if (Array.isArray(txEvents)) {
      for (const ev of txEvents) {
        collected.push(callOrGet<xdr.ContractEvent>(ev, "event"));
      }
    }
    const soroban = callOrGet<unknown>(v4, "sorobanMeta");
    if (soroban) {
      const sorobanEvents = callOrGet<xdr.ContractEvent[] | undefined>(soroban, "events");
      if (Array.isArray(sorobanEvents)) {
        collected.push(...sorobanEvents);
      }
    }
    return collected;
  }
  return [];
}

/**
 * Extract Soroban contract events from a base64-encoded `LedgerCloseMeta` XDR
 * (as produced by Stellar Core / Galexie ledger archives).
 */
export function extractEventsFromLedgerCloseMeta(
  lcmXdrBase64: string,
  network: StellarNetwork,
): NormalizedEvent[] {
  const lcm = xdr.LedgerCloseMeta.fromXDR(lcmXdrBase64, "base64");
  const inner = callOrGet<unknown>(lcm, "v1") ?? callOrGet<unknown>(lcm, "v2");
  if (!inner) {
    return [];
  }

  const ledgerHeaderEntry = callOrGet<unknown>(inner, "ledgerHeader");
  const header = callOrGet<unknown>(ledgerHeaderEntry, "header");
  const ledger = Number(callOrGet<unknown>(header, "ledgerSeq"));
  const scpValue = callOrGet<unknown>(header, "scpValue");
  const closeEpochSec = Number(String(callOrGet<unknown>(scpValue, "closeTime")));
  const ledgerClosedAt = new Date(closeEpochSec * 1000).toISOString();

  const events: NormalizedEvent[] = [];
  const txProcessing = callOrGet<Array<unknown>>(inner, "txProcessing");

  for (let txIdx = 0; txIdx < txProcessing.length; txIdx += 1) {
    const txMeta = txProcessing[txIdx];
    if (!txMeta) continue;
    const resultPair = callOrGet<unknown>(txMeta, "result");
    const rawTxHash = unwrapBytes(callOrGet<unknown>(resultPair, "transactionHash"));
    const txHash = rawTxHash ? Buffer.from(rawTxHash).toString("hex") : "";
    const txResult = callOrGet<unknown>(resultPair, "result");
    const txResultUnion = callOrGet<unknown>(txResult, "result");
    const switchName =
      callOrGet<{ name?: string } | undefined>(txResultUnion, "switch")?.name ??
      callOrGet<string | undefined>(txResultUnion, "type");
    const successful =
      switchName === "txSuccess" || callOrGet<unknown>(txResultUnion, "txSuccess") !== undefined;
    const rawEvents = extractTxEvents(callOrGet<xdr.TransactionMeta>(txMeta, "txApplyProcessing"));

    for (let evIdx = 0; evIdx < rawEvents.length; evIdx += 1) {
      const ev = rawEvents[evIdx];
      if (!ev) continue;
      const bodyUnion = callOrGet<unknown>(ev, "body");
      const body = callOrGet<unknown>(bodyUnion, "v0");
      const contractBytes = unwrapBytes(callOrGet<unknown>(ev, "contractId"));
      const contractId = contractBytes ? StrKey.encodeContract(Buffer.from(contractBytes)) : null;
      const topics = callOrGet<xdr.ScVal[]>(body, "topics");
      const dataVal = callOrGet<xdr.ScVal>(body, "data");

      events.push({
        id: `${String(ledger).padStart(10, "0")}-${String(txIdx).padStart(4, "0")}-${String(evIdx).padStart(4, "0")}`,
        network,
        ledger,
        ledgerClosedAt,
        type: mapContractEventType(callOrGet<xdr.ContractEventType>(ev, "type")),
        contractId,
        txHash,
        topics: topics.map((t) => decodeScVal(t)),
        topicsXdr: topics.map((t) => t.toXDR("base64")),
        data: decodeScVal(dataVal),
        dataXdr: dataVal.toXDR("base64"),
        inSuccessfulContractCall: successful,
      });
    }
  }

  return events;
}

export interface EventBackfillerOptions {
  enricher?: EventEnricher;
  archiveBaseUrl?: string;
  allowPrivateUrls?: boolean;
  archiveFetcher?: LedgerArchiveFetcher;
  maxDeliveryRetries?: number;
  maxPages?: number;
}

export class EventBackfiller {
  private readonly maxPages: number;
  private readonly maxDeliveryRetries: number;

  constructor(
    private readonly repo: EventEngineRepository,
    private readonly rpcPool: RpcPool,
    private readonly options: EventBackfillerOptions = {},
  ) {
    this.maxPages = options.maxPages ?? 25;
    this.maxDeliveryRetries = options.maxDeliveryRetries ?? 5;
  }

  async backfill(request: BackfillRequest): Promise<BackfillResult> {
    if (request.endLedger < request.startLedger) {
      throw new Error("endLedger must be greater than or equal to startLedger");
    }
    const source: BackfillSource = request.source ?? "rpc";
    const sub = request.subscriptionId
      ? await this.repo.getSubscription(request.subscriptionId)
      : null;
    if (request.subscriptionId && !sub) {
      throw new Error("Subscription not found");
    }

    if (source === "archive") {
      return this.backfillFromArchive(request, sub);
    }
    return this.backfillFromRpc(request, sub);
  }

  private async backfillFromRpc(
    request: BackfillRequest,
    sub: Awaited<ReturnType<EventEngineRepository["getSubscription"]>>,
  ): Promise<BackfillResult> {
    const filters: rpc.Api.EventFilter[] = sub
      ? buildRpcEventFilters([sub], false)
      : request.contractIds && request.contractIds.length > 0
        ? [{ contractIds: request.contractIds.slice(0, 5) }]
        : [];

    const maxEvents = Math.min(2000, Math.max(1, request.limit ?? 500));
    const pageSize = Math.min(200, maxEvents);

    let scanned = 0;
    let ingested = 0;
    let enqueued = 0;
    let pages = 0;
    let cursor: string | null = null;

    for (let page = 0; page < this.maxPages && scanned < maxEvents; page += 1) {
      const activeCursor: string | null = cursor;
      const response: rpc.Api.GetEventsResponse = await this.rpcPool.execute(
        request.network,
        (server) =>
          activeCursor
            ? server.getEvents({
                cursor: activeCursor,
                filters,
                limit: Math.min(pageSize, maxEvents - scanned),
              })
            : server.getEvents({
                startLedger: request.startLedger,
                endLedger: request.endLedger,
                filters,
                limit: Math.min(pageSize, maxEvents - scanned),
              }),
      );

      pages += 1;
      for (const raw of response.events) {
        if (raw.ledger > request.endLedger) continue;
        scanned += 1;
        const event = normalizeRpcEvent(request.network, raw);
        if (this.options.enricher) {
          event.enriched = await this.options.enricher.enrich(event);
        }
        const saved = await this.repo.saveEvent(event);
        if (saved) ingested += 1;

        if (sub && matchesEventFilter(event, sub.filter)) {
          const entry = await this.repo.enqueueDelivery({
            subscriptionId: sub.id,
            eventId: `${event.id}:backfill:${request.startLedger}-${request.endLedger}`,
            payload: event,
            maxRetries: this.maxDeliveryRetries,
          });
          if (entry) enqueued += 1;
        }
      }

      if (
        response.events.length < pageSize ||
        !response.cursor ||
        response.cursor === activeCursor
      ) {
        break;
      }
      cursor = response.cursor;
    }

    return { source: "rpc", scanned, ingested, enqueued, pages };
  }

  private async backfillFromArchive(
    request: BackfillRequest,
    sub: Awaited<ReturnType<EventEngineRepository["getSubscription"]>>,
  ): Promise<BackfillResult> {
    const fetcher = this.options.archiveFetcher ?? this.createDefaultArchiveFetcher();
    if (!fetcher) {
      throw new Error(
        "ARCHIVE_BASE_URL is not configured; set ARCHIVE_BASE_URL or use source='rpc'",
      );
    }

    const maxLedgers = 1000;
    if (request.endLedger - request.startLedger + 1 > maxLedgers) {
      throw new Error(`Archive backfill range cannot exceed ${maxLedgers} ledgers per request`);
    }

    let scanned = 0;
    let ingested = 0;
    let enqueued = 0;
    let pages = 0;

    for (let ledger = request.startLedger; ledger <= request.endLedger; ledger += 1) {
      const lcmXdr = await fetcher(request.network, ledger);
      pages += 1;
      if (!lcmXdr) continue;

      const events = extractEventsFromLedgerCloseMeta(lcmXdr, request.network);
      for (const event of events) {
        if (
          request.contractIds &&
          request.contractIds.length > 0 &&
          (!event.contractId || !request.contractIds.includes(event.contractId))
        ) {
          continue;
        }
        scanned += 1;
        if (this.options.enricher) {
          event.enriched = await this.options.enricher.enrich(event);
        }
        const saved = await this.repo.saveEvent(event);
        if (saved) ingested += 1;

        if (sub && matchesEventFilter(event, sub.filter)) {
          const entry = await this.repo.enqueueDelivery({
            subscriptionId: sub.id,
            eventId: `${event.id}:backfill:${request.startLedger}-${request.endLedger}`,
            payload: event,
            maxRetries: this.maxDeliveryRetries,
          });
          if (entry) enqueued += 1;
        }
      }
    }

    return { source: "archive", scanned, ingested, enqueued, pages };
  }

  private createDefaultArchiveFetcher(): LedgerArchiveFetcher | null {
    const baseUrl = this.options.archiveBaseUrl?.trim();
    if (!baseUrl) return null;
    const normalizedBase = baseUrl.replace(/\/+$/, "");
    const allowPrivate = this.options.allowPrivateUrls ?? false;

    return async (network, ledger) => {
      const targetUrl = `${normalizedBase}/${network}/${ledger}.xdr`;
      await assertSafeWebhookUrl(targetUrl, allowPrivate);
      const res = await fetch(targetUrl, { signal: AbortSignal.timeout(15_000) });
      if (res.status === 404) return null;
      if (!res.ok) {
        throw new Error(`Archive fetch failed (${res.status}) for ledger ${ledger}`);
      }
      return (await res.text()).trim();
    };
  }
}
