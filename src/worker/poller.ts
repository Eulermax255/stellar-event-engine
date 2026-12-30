import type { rpc } from "@stellar/stellar-sdk";
import { STELLAR_NETWORKS, type StellarNetwork } from "../config/networks";
import type { EventEnricher } from "../decoder/enricher";
import type { EventEngineRepository, NormalizedEvent, SorobanEventType } from "../db/types";
import { decodeScVal } from "../decoder/scval";
import { matchesEventFilter } from "../matcher/filter";
import { buildRpcEventFilters, isExpiredCursorError } from "../matcher/rpcFilter";
import type { RpcPool } from "../rpc/pool";
import type { EventStreamHub } from "../stream/hub";
import { logger } from "../utils/logger";

export interface PollEventsSummary {
  ingested: number;
  enqueued: number;
  pages: number;
  cursorResets: number;
  errors: Array<{ network: StellarNetwork; message: string }>;
  ranAt: string;
}

export interface EventPollerOptions {
  intervalMs: number;
  maxEventsPerPoll?: number;
  maxPagesPerPoll?: number;
  historyLimit?: number;
  maxDeliveryRetries?: number;
  enricher?: EventEnricher;
  onCursorReset?: (network: StellarNetwork) => void;
}

export function normalizeRpcEvent(
  network: StellarNetwork,
  raw: rpc.Api.EventResponse,
): NormalizedEvent {
  return {
    id: raw.id,
    network,
    ledger: raw.ledger,
    ledgerClosedAt: raw.ledgerClosedAt,
    type: raw.type as SorobanEventType,
    contractId: raw.contractId ? raw.contractId.toString() : null,
    txHash: raw.txHash,
    topics: raw.topic.map((t) => decodeScVal(t)),
    topicsXdr: raw.topic.map((t) => t.toXDR("base64")),
    data: decodeScVal(raw.value),
    dataXdr: raw.value.toXDR("base64"),
    inSuccessfulContractCall: raw.inSuccessfulContractCall ?? true,
  };
}

export class EventPoller {
  private timer: NodeJS.Timeout | null = null;
  private inFlight = false;

  constructor(
    private readonly repo: EventEngineRepository,
    private readonly rpcPool: RpcPool,
    private readonly hub: EventStreamHub,
    private readonly options: EventPollerOptions,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.runOnce().catch((err) => {
        logger.error({ err }, "Scheduled event poll failed");
      });
    }, this.options.intervalMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async runOnce(): Promise<PollEventsSummary> {
    if (this.inFlight) {
      return {
        ingested: 0,
        enqueued: 0,
        pages: 0,
        cursorResets: 0,
        errors: [],
        ranAt: new Date().toISOString(),
      };
    }
    this.inFlight = true;
    const summary: PollEventsSummary = {
      ingested: 0,
      enqueued: 0,
      pages: 0,
      cursorResets: 0,
      errors: [],
      ranAt: new Date().toISOString(),
    };

    try {
      const executePoll = async (): Promise<PollEventsSummary> => {
        const allSubs = (await this.repo.listSubscriptions()).filter((s) => s.enabled);

        for (const network of STELLAR_NETWORKS) {
          const netSubs = allSubs.filter((s) => s.network === network);
          if (netSubs.length === 0 && !this.hub.hasSubscribersForNetwork(network)) continue;

          try {
            const rpcFilters = buildRpcEventFilters(
              netSubs,
              this.hub.hasUnfilteredSubscribersForNetwork(network),
            );
            const limit = this.options.maxEventsPerPoll ?? 100;
            const maxPages = this.options.maxPagesPerPoll ?? 10;

            let cursor = await this.repo.getCursor(network);
            let pagingToken = cursor?.pagingToken ?? null;
            let lastLedger = cursor?.lastLedger;

            for (let page = 0; page < maxPages; page += 1) {
              let response: rpc.Api.GetEventsResponse;
              try {
                response = await this.fetchEventsPage(network, {
                  pagingToken,
                  lastLedger,
                  filters: rpcFilters,
                  limit,
                });
              } catch (err) {
                if ((pagingToken || lastLedger !== undefined) && isExpiredCursorError(err)) {
                  summary.cursorResets += 1;
                  this.options.onCursorReset?.(network);
                  const latestLedger = await this.rpcPool.execute(
                    network,
                    async (server) => (await server.getLatestLedger()).sequence,
                  );
                  logger.warn(
                    { network, previousLedger: lastLedger, latestLedger },
                    "Soroban RPC cursor expired outside retention window; resetting to latest ledger",
                  );
                  pagingToken = null;
                  lastLedger = latestLedger - 1;
                  cursor = await this.repo.setCursor(network, latestLedger, null);
                  response = await this.fetchEventsPage(network, {
                    pagingToken: null,
                    lastLedger,
                    filters: rpcFilters,
                    limit,
                  });
                } else {
                  throw err;
                }
              }

              summary.pages += 1;
              let highestLedger = cursor?.lastLedger ?? response.latestLedger;

              for (const rawEvent of response.events) {
                const event = normalizeRpcEvent(network, rawEvent);
                if (this.options.enricher) {
                  event.enriched = await this.options.enricher.enrich(event);
                }
                highestLedger = Math.max(highestLedger, event.ledger);

                const isNew = await this.repo.saveEvent(event);
                if (!isNew) continue;

                summary.ingested += 1;
                this.hub.publish(event);

                for (const sub of netSubs) {
                  if (!matchesEventFilter(event, sub.filter)) continue;
                  const enqueued = await this.repo.enqueueDelivery({
                    subscriptionId: sub.id,
                    eventId: event.id,
                    payload: event,
                    maxRetries: this.options.maxDeliveryRetries ?? 5,
                  });
                  if (enqueued) summary.enqueued += 1;
                }
              }

              const nextToken = response.cursor ?? pagingToken ?? null;
              cursor = await this.repo.setCursor(network, highestLedger, nextToken);
              lastLedger = highestLedger;

              if (
                response.events.length < limit ||
                !response.cursor ||
                response.cursor === pagingToken
              ) {
                break;
              }
              pagingToken = response.cursor;
            }
          } catch (err) {
            const message = err instanceof Error ? err.message : "Unknown RPC error";
            summary.errors.push({ network, message });
            logger.error({ err, network }, "Failed to poll Soroban events for network");
          }
        }

        if (summary.ingested > 0 && this.options.historyLimit) {
          await this.repo.pruneEvents(this.options.historyLimit);
        }
        return summary;
      };

      if (this.repo.withPollLock) {
        const lockedResult = await this.repo.withPollLock(executePoll);
        return lockedResult ?? summary;
      }
      return await executePoll();
    } finally {
      this.inFlight = false;
    }
  }

  private async fetchEventsPage(
    network: StellarNetwork,
    params: {
      pagingToken: string | null;
      lastLedger: number | undefined;
      filters: rpc.Api.EventFilter[];
      limit: number;
    },
  ): Promise<rpc.Api.GetEventsResponse> {
    return this.rpcPool.execute(network, async (server) => {
      if (params.pagingToken) {
        return server.getEvents({
          cursor: params.pagingToken,
          filters: params.filters,
          limit: params.limit,
        });
      }
      const startLedger =
        params.lastLedger !== undefined
          ? params.lastLedger + 1
          : (await server.getLatestLedger()).sequence;
      return server.getEvents({
        startLedger,
        filters: params.filters,
        limit: params.limit,
      });
    });
  }
}
