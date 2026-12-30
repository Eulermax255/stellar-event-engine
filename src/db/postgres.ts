import crypto from "node:crypto";
import type { StellarNetwork } from "../config/networks";
import type {
  CreateSubscriptionInput,
  DeliveryOutboxEntry,
  EnrichedEvent,
  EventEngineRepository,
  EventFilter,
  NetworkCursor,
  NormalizedEvent,
  QueryEventsFilter,
  Subscription,
  UpdateSubscriptionInput,
} from "./types";

export interface PgQueryResult<R = Record<string, unknown>> {
  rows: R[];
  rowCount: number | null;
}

export interface PgClientLike {
  query<R = Record<string, unknown>>(text: string, values?: unknown[]): Promise<PgQueryResult<R>>;
  release(): void;
}

export interface PgPoolLike {
  query<R = Record<string, unknown>>(text: string, values?: unknown[]): Promise<PgQueryResult<R>>;
  connect?(): Promise<PgClientLike>;
  end(): Promise<void>;
}

const POLL_ADVISORY_LOCK_KEY = 88421094123;

export const POSTGRES_MIGRATION_SQL = `
CREATE TABLE IF NOT EXISTS subscriptions (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  network TEXT NOT NULL,
  filter_json JSONB NOT NULL,
  sink_type TEXT NOT NULL,
  sink_config_json JSONB NOT NULL,
  enabled BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subs_network_enabled ON subscriptions(network, enabled);

CREATE TABLE IF NOT EXISTS cursors (
  network TEXT PRIMARY KEY,
  last_ledger BIGINT NOT NULL,
  paging_token TEXT,
  updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
  id TEXT PRIMARY KEY,
  network TEXT NOT NULL,
  ledger BIGINT NOT NULL,
  ledger_closed_at TIMESTAMPTZ NOT NULL,
  type TEXT NOT NULL,
  contract_id TEXT,
  tx_hash TEXT NOT NULL,
  topics_json JSONB NOT NULL,
  topics_xdr_json JSONB NOT NULL,
  data_json JSONB NOT NULL,
  data_xdr TEXT NOT NULL,
  in_successful_contract_call BOOLEAN NOT NULL DEFAULT TRUE,
  enriched_json JSONB
);

ALTER TABLE events ADD COLUMN IF NOT EXISTS enriched_json JSONB;

CREATE INDEX IF NOT EXISTS idx_events_net_ledger ON events(network, ledger DESC);
CREATE INDEX IF NOT EXISTS idx_events_contract ON events(contract_id, ledger DESC);

CREATE TABLE IF NOT EXISTS delivery_outbox (
  id TEXT PRIMARY KEY,
  subscription_id TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  event_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  payload_json JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  max_retries INTEGER NOT NULL DEFAULT 5,
  last_error TEXT,
  next_retry_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_status_retry ON delivery_outbox(status, next_retry_at);
`;

function toIso(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  return new Date(String(value)).toISOString();
}

function parseJsonField<T>(value: unknown): T {
  if (typeof value === "string") {
    return JSON.parse(value) as T;
  }
  return value as T;
}

function mapSubscription(row: Record<string, unknown>): Subscription {
  return {
    id: String(row.id),
    name: String(row.name),
    network: row.network as StellarNetwork,
    filter: parseJsonField<EventFilter>(row.filter_json),
    sinkType: row.sink_type as Subscription["sinkType"],
    sinkConfig: parseJsonField<Record<string, unknown>>(row.sink_config_json),
    enabled: Boolean(row.enabled),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
}

function mapCursor(row: Record<string, unknown>): NetworkCursor {
  return {
    network: row.network as StellarNetwork,
    lastLedger: Number(row.last_ledger),
    pagingToken: row.paging_token ? String(row.paging_token) : null,
    updatedAt: toIso(row.updated_at),
  };
}

function mapEvent(row: Record<string, unknown>): NormalizedEvent {
  return {
    id: String(row.id),
    network: row.network as StellarNetwork,
    ledger: Number(row.ledger),
    ledgerClosedAt: toIso(row.ledger_closed_at),
    type: row.type as NormalizedEvent["type"],
    contractId: row.contract_id ? String(row.contract_id) : null,
    txHash: String(row.tx_hash),
    topics: parseJsonField<unknown[]>(row.topics_json),
    topicsXdr: parseJsonField<string[]>(row.topics_xdr_json),
    data: parseJsonField<unknown>(row.data_json),
    dataXdr: String(row.data_xdr),
    inSuccessfulContractCall: Boolean(row.in_successful_contract_call),
    enriched: row.enriched_json ? parseJsonField<EnrichedEvent>(row.enriched_json) : null,
  };
}

function mapOutbox(row: Record<string, unknown>): DeliveryOutboxEntry {
  return {
    id: String(row.id),
    subscriptionId: String(row.subscription_id),
    eventId: String(row.event_id),
    idempotencyKey: String(row.idempotency_key),
    payload: parseJsonField<NormalizedEvent>(row.payload_json),
    status: row.status as DeliveryOutboxEntry["status"],
    attempts: Number(row.attempts),
    maxRetries: Number(row.max_retries),
    lastError: row.last_error ? String(row.last_error) : null,
    nextRetryAt: toIso(row.next_retry_at),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
}

/**
 * Async PostgreSQL repository adapter for multi-replica deployments.
 */
export class PostgresRepository implements EventEngineRepository {
  constructor(private readonly pool: PgPoolLike) {}

  async migrate(): Promise<void> {
    await this.pool.query(POSTGRES_MIGRATION_SQL);
  }

  async createSubscription(input: CreateSubscriptionInput): Promise<Subscription> {
    const id = crypto.randomUUID();
    const now = new Date().toISOString();
    await this.pool.query(
      `INSERT INTO subscriptions (
        id, name, network, filter_json, sink_type, sink_config_json, enabled, created_at, updated_at
      ) VALUES ($1,$2,$3,$4::jsonb,$5,$6::jsonb,$7,$8,$9)`,
      [
        id,
        input.name,
        input.network,
        JSON.stringify(input.filter),
        input.sinkType,
        JSON.stringify(input.sinkConfig),
        input.enabled !== false,
        now,
        now,
      ],
    );
    return {
      id,
      name: input.name,
      network: input.network,
      filter: input.filter,
      sinkType: input.sinkType,
      sinkConfig: input.sinkConfig,
      enabled: input.enabled !== false,
      createdAt: now,
      updatedAt: now,
    };
  }

  async getSubscription(id: string): Promise<Subscription | null> {
    const res = await this.pool.query<Record<string, unknown>>(
      "SELECT * FROM subscriptions WHERE id = $1",
      [id],
    );
    const row = res.rows[0];
    return row ? mapSubscription(row) : null;
  }

  async listSubscriptions(network?: StellarNetwork): Promise<Subscription[]> {
    const res = network
      ? await this.pool.query<Record<string, unknown>>(
          "SELECT * FROM subscriptions WHERE network = $1 ORDER BY created_at DESC",
          [network],
        )
      : await this.pool.query<Record<string, unknown>>(
          "SELECT * FROM subscriptions ORDER BY created_at DESC",
        );
    return res.rows.map(mapSubscription);
  }

  async updateSubscription(
    id: string,
    input: UpdateSubscriptionInput,
  ): Promise<Subscription | null> {
    const existing = await this.getSubscription(id);
    if (!existing) return null;
    const now = new Date().toISOString();
    const res = await this.pool.query<Record<string, unknown>>(
      `UPDATE subscriptions SET
        name = $1, network = $2, filter_json = $3::jsonb, sink_type = $4,
        sink_config_json = $5::jsonb, enabled = $6, updated_at = $7
      WHERE id = $8
      RETURNING *`,
      [
        input.name ?? existing.name,
        input.network ?? existing.network,
        JSON.stringify(input.filter ?? existing.filter),
        input.sinkType ?? existing.sinkType,
        JSON.stringify(input.sinkConfig ?? existing.sinkConfig),
        input.enabled ?? existing.enabled,
        now,
        id,
      ],
    );
    const row = res.rows[0];
    return row ? mapSubscription(row) : null;
  }

  async deleteSubscription(id: string): Promise<boolean> {
    const res = await this.pool.query("DELETE FROM subscriptions WHERE id = $1", [id]);
    return (res.rowCount ?? 0) > 0;
  }

  async getCursor(network: StellarNetwork): Promise<NetworkCursor | null> {
    const res = await this.pool.query<Record<string, unknown>>(
      "SELECT * FROM cursors WHERE network = $1",
      [network],
    );
    const row = res.rows[0];
    return row ? mapCursor(row) : null;
  }

  async setCursor(
    network: StellarNetwork,
    lastLedger: number,
    pagingToken: string | null,
  ): Promise<NetworkCursor> {
    const updatedAt = new Date().toISOString();
    await this.pool.query(
      `INSERT INTO cursors (network, last_ledger, paging_token, updated_at)
       VALUES ($1,$2,$3,$4)
       ON CONFLICT(network) DO UPDATE SET
         last_ledger = EXCLUDED.last_ledger,
         paging_token = EXCLUDED.paging_token,
         updated_at = EXCLUDED.updated_at`,
      [network, lastLedger, pagingToken, updatedAt],
    );
    return { network, lastLedger, pagingToken, updatedAt };
  }

  async listCursors(): Promise<NetworkCursor[]> {
    const res = await this.pool.query<Record<string, unknown>>(
      "SELECT * FROM cursors ORDER BY network ASC",
    );
    return res.rows.map(mapCursor);
  }

  async saveEvent(event: NormalizedEvent): Promise<boolean> {
    const res = await this.pool.query(
      `INSERT INTO events (
        id, network, ledger, ledger_closed_at, type, contract_id, tx_hash,
        topics_json, topics_xdr_json, data_json, data_xdr, in_successful_contract_call,
        enriched_json
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,$10::jsonb,$11,$12,$13::jsonb)
      ON CONFLICT (id) DO NOTHING`,
      [
        event.id,
        event.network,
        event.ledger,
        event.ledgerClosedAt,
        event.type,
        event.contractId,
        event.txHash,
        JSON.stringify(event.topics),
        JSON.stringify(event.topicsXdr),
        JSON.stringify(event.data),
        event.dataXdr,
        event.inSuccessfulContractCall,
        event.enriched ? JSON.stringify(event.enriched) : null,
      ],
    );
    return (res.rowCount ?? 0) > 0;
  }

  async listEvents(filter: QueryEventsFilter = {}): Promise<NormalizedEvent[]> {
    const clauses: string[] = [];
    const params: unknown[] = [];

    if (filter.network) {
      params.push(filter.network);
      clauses.push(`network = $${params.length}`);
    }
    if (filter.contractId) {
      params.push(filter.contractId);
      clauses.push(`contract_id = $${params.length}`);
    }
    if (filter.startLedger !== undefined) {
      params.push(filter.startLedger);
      clauses.push(`ledger >= $${params.length}`);
    }
    if (filter.endLedger !== undefined) {
      params.push(filter.endLedger);
      clauses.push(`ledger <= $${params.length}`);
    }

    const limit = Math.min(500, Math.max(1, filter.limit ?? 50));
    params.push(limit);
    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const res = await this.pool.query<Record<string, unknown>>(
      `SELECT * FROM events ${where} ORDER BY ledger DESC, id DESC LIMIT $${params.length}`,
      params,
    );
    return res.rows.map(mapEvent);
  }

  async pruneEvents(maxRows: number): Promise<number> {
    const countRes = await this.pool.query<{ cnt: string | number }>(
      "SELECT COUNT(*) AS cnt FROM events",
    );
    const total = Number(countRes.rows[0]?.cnt ?? 0);
    const excess = total - maxRows;
    if (excess <= 0) return 0;
    const res = await this.pool.query(
      `DELETE FROM events WHERE id IN (
         SELECT id FROM events ORDER BY ledger ASC, id ASC LIMIT $1
       )`,
      [excess],
    );
    return res.rowCount ?? 0;
  }

  async enqueueDelivery(input: {
    subscriptionId: string;
    eventId: string;
    payload: NormalizedEvent;
    maxRetries: number;
  }): Promise<DeliveryOutboxEntry | null> {
    const id = crypto.randomUUID();
    const now = new Date().toISOString();
    const idempotencyKey = `${input.subscriptionId}:${input.eventId}`;
    const res = await this.pool.query<Record<string, unknown>>(
      `INSERT INTO delivery_outbox (
        id, subscription_id, event_id, idempotency_key, payload_json,
        status, attempts, max_retries, next_retry_at, created_at, updated_at
      ) VALUES ($1,$2,$3,$4,$5::jsonb,'pending',0,$6,$7,$8,$9)
      ON CONFLICT (idempotency_key) DO NOTHING
      RETURNING *`,
      [
        id,
        input.subscriptionId,
        input.eventId,
        idempotencyKey,
        JSON.stringify(input.payload),
        input.maxRetries,
        now,
        now,
        now,
      ],
    );
    const row = res.rows[0];
    return row ? mapOutbox(row) : null;
  }

  async listDueDeliveries(limit = 50): Promise<DeliveryOutboxEntry[]> {
    const now = new Date().toISOString();
    const res = await this.pool.query<Record<string, unknown>>(
      `SELECT * FROM delivery_outbox
       WHERE status = 'pending' AND next_retry_at <= $1
       ORDER BY created_at ASC LIMIT $2`,
      [now, limit],
    );
    return res.rows.map(mapOutbox);
  }

  async claimDueDeliveries(limit = 50, leaseMs = 60_000): Promise<DeliveryOutboxEntry[]> {
    const now = Date.now();
    const nowIso = new Date(now).toISOString();
    const leaseUntilIso = new Date(now + leaseMs).toISOString();
    const res = await this.pool.query<Record<string, unknown>>(
      `UPDATE delivery_outbox
       SET next_retry_at = $1, updated_at = $2
       WHERE id IN (
         SELECT id FROM delivery_outbox
         WHERE status = 'pending' AND next_retry_at <= $2
         ORDER BY created_at ASC
         LIMIT $3
         FOR UPDATE SKIP LOCKED
       )
       RETURNING *`,
      [leaseUntilIso, nowIso, limit],
    );
    return res.rows.map(mapOutbox);
  }

  async withPollLock<T>(fn: () => Promise<T>): Promise<T | null> {
    const client = this.pool.connect ? await this.pool.connect() : null;
    const executor = client ?? this.pool;
    try {
      const lockRes = await executor.query<{ locked: boolean }>(
        "SELECT pg_try_advisory_lock($1) AS locked",
        [POLL_ADVISORY_LOCK_KEY],
      );
      if (!lockRes.rows[0]?.locked) {
        return null;
      }
      try {
        return await fn();
      } finally {
        await executor
          .query("SELECT pg_advisory_unlock($1)", [POLL_ADVISORY_LOCK_KEY])
          .catch(() => undefined);
      }
    } finally {
      client?.release();
    }
  }

  async markDelivered(id: string): Promise<void> {
    const now = new Date().toISOString();
    await this.pool.query(
      `UPDATE delivery_outbox
       SET status = 'delivered', attempts = attempts + 1, last_error = NULL, updated_at = $1
       WHERE id = $2`,
      [now, id],
    );
  }

  async markDeliveryFailure(
    id: string,
    errorMessage: string,
    backoffMs: number,
    deadLetter: boolean,
  ): Promise<void> {
    const now = Date.now();
    await this.pool.query(
      `UPDATE delivery_outbox
       SET status = $1, attempts = attempts + 1, last_error = $2, next_retry_at = $3, updated_at = $4
       WHERE id = $5`,
      [
        deadLetter ? "dead_letter" : "pending",
        errorMessage,
        new Date(now + backoffMs).toISOString(),
        new Date(now).toISOString(),
        id,
      ],
    );
  }

  async listDeadLetterDeliveries(limit = 50): Promise<DeliveryOutboxEntry[]> {
    const res = await this.pool.query<Record<string, unknown>>(
      `SELECT * FROM delivery_outbox
       WHERE status = 'dead_letter'
       ORDER BY updated_at DESC LIMIT $1`,
      [limit],
    );
    return res.rows.map(mapOutbox);
  }

  async retryDeadLetterDelivery(id: string): Promise<DeliveryOutboxEntry | null> {
    const now = new Date().toISOString();
    const res = await this.pool.query<Record<string, unknown>>(
      `UPDATE delivery_outbox
       SET status = 'pending', attempts = 0, next_retry_at = $1, updated_at = $2
       WHERE id = $3 AND status = 'dead_letter'
       RETURNING *`,
      [now, now, id],
    );
    const row = res.rows[0];
    return row ? mapOutbox(row) : null;
  }

  async ping(): Promise<boolean> {
    const res = await this.pool.query<{ ok: number }>("SELECT 1 AS ok");
    return Number(res.rows[0]?.ok) === 1;
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
