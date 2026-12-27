import type { rpc } from "@stellar/stellar-sdk";
import { STELLAR_NETWORKS, type StellarNetwork } from "../config/networks";
import type { EventEngineRepository, NormalizedEvent, SorobanEventType } from "../db/types";
import { decodeScVal } from "../decoder/scval";
import { matchesEventFilter } from "../matcher/filter";
import type { RpcPool } from "../rpc/pool";
import type { EventStreamHub } from "../stream/hub";
import { logger } from "../utils/logger";

export interface PollEventsSummary {
  ingested: number;
  enqueued: number;
  errors: Array<{ network: StellarNetwork; message: string }>;
  ranAt: string;
}

export interface EventPollerOptions {
  intervalMs: number;
  maxEventsPerPoll?: number;
  historyLimit?: number;
  maxDeliveryRetries?: number;
}

function normalizeRpcEvent(network: StellarNetwork, raw: rpc.Api.EventResponse): NormalizedEvent {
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
      return { ingested: 0, enqueued: 0, errors: [], ranAt: new Date().toISOString() };
    }
    this.inFlight = true;
    const summary: PollEventsSummary = {
      ingested: 0,
      enqueued: 0,
      errors: [],
      ranAt: new Date().toISOString(),
    };

    try {
      const allSubs = this.repo.listSubscriptions().filter((s) => s.enabled);

      for (const network of STELLAR_NETWORKS) {
        const netSubs = allSubs.filter((s) => s.network === network);
        if (netSubs.length === 0 && this.hub.getSubscriberCount() === 0) continue;

        try {
          const cursor = this.repo.getCursor(network);
          const limit = this.options.maxEventsPerPoll ?? 100;
          const response = await this.rpcPool.execute(network, async (server) => {
            if (cursor?.pagingToken) {
              return server.getEvents({
                cursor: cursor.pagingToken,
                filters: [],
                limit,
              });
            }
            const startLedger =
              cursor?.lastLedger !== undefined
                ? cursor.lastLedger + 1
                : (await server.getLatestLedger()).sequence;
            return server.getEvents({
              startLedger,
              filters: [],
              limit,
            });
          });

          let highestLedger = cursor?.lastLedger ?? response.latestLedger;
          for (const rawEvent of response.events) {
            const event = normalizeRpcEvent(network, rawEvent);
            highestLedger = Math.max(highestLedger, event.ledger);

            const isNew = this.repo.saveEvent(event);
            if (!isNew) continue;

            summary.ingested += 1;
            this.hub.publish(event);

            for (const sub of netSubs) {
              if (!matchesEventFilter(event, sub.filter)) continue;
              const enqueued = this.repo.enqueueDelivery({
                subscriptionId: sub.id,
                eventId: event.id,
                payload: event,
                maxRetries: this.options.maxDeliveryRetries ?? 5,
              });
              if (enqueued) summary.enqueued += 1;
            }
          }

          this.repo.setCursor(
            network,
            highestLedger,
            response.cursor ?? cursor?.pagingToken ?? null,
          );
        } catch (err) {
          const message = err instanceof Error ? err.message : "Unknown RPC error";
          summary.errors.push({ network, message });
          logger.error({ err, network }, "Failed to poll Soroban events for network");
        }
      }

      if (summary.ingested > 0 && this.options.historyLimit) {
        this.repo.pruneEvents(this.options.historyLimit);
      }
      return summary;
    } finally {
      this.inFlight = false;
    }
  }
}
