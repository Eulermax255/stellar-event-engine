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
  // Subscriptions
  createSubscription(input: CreateSubscriptionInput): Subscription;
  getSubscription(id: string): Subscription | null;
  listSubscriptions(network?: StellarNetwork): Subscription[];
  updateSubscription(id: string, input: UpdateSubscriptionInput): Subscription | null;
  deleteSubscription(id: string): boolean;

  // Cursors
  getCursor(network: StellarNetwork): NetworkCursor | null;
  setCursor(network: StellarNetwork, lastLedger: number, pagingToken: string | null): NetworkCursor;
  listCursors(): NetworkCursor[];

  // Event history archive
  saveEvent(event: NormalizedEvent): boolean;
  listEvents(filter?: QueryEventsFilter): NormalizedEvent[];
  pruneEvents(maxRows: number): number;

  // Outbox & DLQ
  enqueueDelivery(input: {
    subscriptionId: string;
    eventId: string;
    payload: NormalizedEvent;
    maxRetries: number;
  }): DeliveryOutboxEntry | null;
  listDueDeliveries(limit?: number): DeliveryOutboxEntry[];
  markDelivered(id: string): void;
  markDeliveryFailure(
    id: string,
    errorMessage: string,
    backoffMs: number,
    deadLetter: boolean,
  ): void;
  listDeadLetterDeliveries(limit?: number): DeliveryOutboxEntry[];
  retryDeadLetterDelivery(id: string): DeliveryOutboxEntry | null;

  // Lifecycle
  ping(): boolean;
  close(): void;
}
