import type { StellarNetwork } from "../config/networks";

export type SorobanEventType = "contract" | "system" | "diagnostic";
export type SinkType = "webhook" | "slack" | "redis";
export type DeliveryStatus = "pending" | "delivered" | "dead_letter";

export interface EventFilter {
  contractIds?: string[];
  eventType?: SorobanEventType | "all";
  /**
   * Topic wildcard patterns matched against decoded topic values converted to strings.
   * `*` matches a single segment; `**` matches zero or more remaining segments.
   */
  topicPattern?: string[];
}

export interface EnrichedEvent {
  standard: "sep41" | "contract_spec";
  eventName: string;
  asset?: { raw: string; code: string; issuer: string | null };
  fields: Record<string, unknown>;
}

export interface NormalizedEvent {
  id: string;
  network: StellarNetwork;
  ledger: number;
  ledgerClosedAt: string;
  type: SorobanEventType;
  contractId: string | null;
  txHash: string;
  topics: unknown[];
  topicsXdr: string[];
  data: unknown;
  dataXdr: string;
  inSuccessfulContractCall: boolean;
  enriched?: EnrichedEvent | null;
}

export interface Subscription {
  id: string;
  name: string;
  network: StellarNetwork;
  filter: EventFilter;
  sinkType: SinkType;
  sinkConfig: Record<string, unknown>;
  enabled: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface CreateSubscriptionInput {
  name: string;
  network: StellarNetwork;
  filter: EventFilter;
  sinkType: SinkType;
  sinkConfig: Record<string, unknown>;
  enabled?: boolean;
}

export type UpdateSubscriptionInput = Partial<CreateSubscriptionInput>;

export interface NetworkCursor {
  network: StellarNetwork;
  lastLedger: number;
  pagingToken: string | null;
  updatedAt: string;
}

export interface DeliveryOutboxEntry {
  id: string;
  subscriptionId: string;
  eventId: string;
  idempotencyKey: string;
  payload: NormalizedEvent;
  status: DeliveryStatus;
  attempts: number;
  maxRetries: number;
  lastError: string | null;
  nextRetryAt: string;
  createdAt: string;
  updatedAt: string;
}

export interface QueryEventsFilter {
  network?: StellarNetwork;
  contractId?: string;
  startLedger?: number;
  endLedger?: number;
  limit?: number;
}

export interface EventEngineRepository {
  migrate?(): Promise<void>;

  // Subscriptions
  createSubscription(input: CreateSubscriptionInput): Promise<Subscription>;
  getSubscription(id: string): Promise<Subscription | null>;
  listSubscriptions(network?: StellarNetwork): Promise<Subscription[]>;
  updateSubscription(id: string, input: UpdateSubscriptionInput): Promise<Subscription | null>;
  deleteSubscription(id: string): Promise<boolean>;

  // Cursors
  getCursor(network: StellarNetwork): Promise<NetworkCursor | null>;
  setCursor(
    network: StellarNetwork,
    lastLedger: number,
    pagingToken: string | null,
  ): Promise<NetworkCursor>;
  listCursors(): Promise<NetworkCursor[]>;

  // Event history archive
  saveEvent(event: NormalizedEvent): Promise<boolean>;
  listEvents(filter?: QueryEventsFilter): Promise<NormalizedEvent[]>;
  pruneEvents(maxRows: number): Promise<number>;

  // Outbox & DLQ
  enqueueDelivery(input: {
    subscriptionId: string;
    eventId: string;
    payload: NormalizedEvent;
    maxRetries: number;
  }): Promise<DeliveryOutboxEntry | null>;
  listDueDeliveries(limit?: number): Promise<DeliveryOutboxEntry[]>;
  claimDueDeliveries(limit?: number, leaseMs?: number): Promise<DeliveryOutboxEntry[]>;
  markDelivered(id: string): Promise<void>;
  markDeliveryFailure(
    id: string,
    errorMessage: string,
    backoffMs: number,
    deadLetter: boolean,
  ): Promise<void>;
  listDeadLetterDeliveries(limit?: number): Promise<DeliveryOutboxEntry[]>;
  retryDeadLetterDelivery(id: string): Promise<DeliveryOutboxEntry | null>;

  // Multi-replica coordination
  withPollLock?<T>(fn: () => Promise<T>): Promise<T | null>;

  // Lifecycle
  ping(): Promise<boolean>;
  close(): Promise<void>;
}
