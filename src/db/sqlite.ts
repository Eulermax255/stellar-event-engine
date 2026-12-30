import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";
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

interface SubscriptionRow {
  id: string;
  name: string;
  network: StellarNetwork;
  filter_json: string;
  sink_type: Subscription["sinkType"];
  sink_config_json: string;
  enabled: number;
  created_at: string;
  updated_at: string;
}

interface CursorRow {
  network: StellarNetwork;
  last_ledger: number;
  paging_token: string | null;
  updated_at: string;
}

interface EventRow {
  id: string;
  network: StellarNetwork;
  ledger: number;
  ledger_closed_at: string;
  type: NormalizedEvent["type"];
  contract_id: string | null;
  tx_hash: string;
  topics_json: string;
  topics_xdr_json: string;
  data_json: string;
  data_xdr: string;
  in_successful_contract_call: number;
  enriched_json: string | null;
}

interface OutboxRow {
  id: string;
  subscription_id: string;
  event_id: string;
  idempotency_key: string;
  payload_json: string;
  status: DeliveryOutboxEntry["status"];
  attempts: number;
  max_retries: number;
  last_error: string | null;
  next_retry_at: string;
  created_at: string;
  updated_at: string;
}

function mapSubscription(row: SubscriptionRow): Subscription {
  return {
    id: row.id,
    name: row.name,
    network: row.network,
    filter: JSON.parse(row.filter_json) as EventFilter,
    sinkType: row.sink_type,
    sinkConfig: JSON.parse(row.sink_config_json) as Record<string, unknown>,
    enabled: row.enabled === 1,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function mapCursor(row: CursorRow): NetworkCursor {
  return {
    network: row.network,
    lastLedger: row.last_ledger,
    pagingToken: row.paging_token,
    updatedAt: row.updated_at,
  };
}

function mapEvent(row: EventRow): NormalizedEvent {
  return {
    id: row.id,
    network: row.network,
    ledger: row.ledger,
    ledgerClosedAt: row.ledger_closed_at,
    type: row.type,
    contractId: row.contract_id,
    txHash: row.tx_hash,
    topics: JSON.parse(row.topics_json) as unknown[],
    topicsXdr: JSON.parse(row.topics_xdr_json) as string[],
    data: JSON.parse(row.data_json) as unknown,
    dataXdr: row.data_xdr,
    inSuccessfulContractCall: row.in_successful_contract_call === 1,
    enriched: row.enriched_json ? (JSON.parse(row.enriched_json) as EnrichedEvent) : null,
  };
}

function mapOutbox(row: OutboxRow): DeliveryOutboxEntry {
  return {
    id: row.id,
    subscriptionId: row.subscription_id,
    eventId: row.event_id,
    idempotencyKey: row.idempotency_key,
    payload: JSON.parse(row.payload_json) as NormalizedEvent,
    status: row.status,
    attempts: row.attempts,
    maxRetries: row.max_retries,
    lastError: row.last_error,
    nextRetryAt: row.next_retry_at,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

export class SqliteRepository implements EventEngineRepository {
  private readonly db: Database.Database;

  constructor(dbPath: string) {
    if (dbPath !== ":memory:") {
      fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    }
    this.db = new Database(dbPath);
    this.db.pragma("journal_mode = WAL");
    this.db.pragma("foreign_keys = ON");
    this.migrateSync();
  }

  async migrate(): Promise<void> {
    this.migrateSync();
  }

  private migrateSync(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS subscriptions (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        network TEXT NOT NULL,
        filter_json TEXT NOT NULL,
        sink_type TEXT NOT NULL,
        sink_config_json TEXT NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_subs_network_enabled ON subscriptions(network, enabled);

      CREATE TABLE IF NOT EXISTS cursors (
        network TEXT PRIMARY KEY,
        last_ledger INTEGER NOT NULL,
        paging_token TEXT,
        updated_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS events (
        id TEXT PRIMARY KEY,
        network TEXT NOT NULL,
        ledger INTEGER NOT NULL,
        ledger_closed_at TEXT NOT NULL,
        type TEXT NOT NULL,
        contract_id TEXT,
        tx_hash TEXT NOT NULL,
        topics_json TEXT NOT NULL,
        topics_xdr_json TEXT NOT NULL,
        data_json TEXT NOT NULL,
        data_xdr TEXT NOT NULL,
        in_successful_contract_call INTEGER NOT NULL DEFAULT 1,
        enriched_json TEXT
      );

      CREATE INDEX IF NOT EXISTS idx_events_net_ledger ON events(network, ledger DESC);
      CREATE INDEX IF NOT EXISTS idx_events_contract ON events(contract_id, ledger DESC);

      CREATE TABLE IF NOT EXISTS delivery_outbox (
        id TEXT PRIMARY KEY,
        subscription_id TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
        event_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL UNIQUE,
        payload_json TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 5,
        last_error TEXT,
        next_retry_at TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_outbox_status_retry ON delivery_outbox(status, next_retry_at);
    `);

    const columns = this.db.prepare("PRAGMA table_info(events)").all() as Array<{ name: string }>;
    if (!columns.some((c) => c.name === "enriched_json")) {
      this.db.exec("ALTER TABLE events ADD COLUMN enriched_json TEXT");
    }
  }

  async createSubscription(input: CreateSubscriptionInput): Promise<Subscription> {
    const id = crypto.randomUUID();
    const now = new Date().toISOString();
    this.db
      .prepare(
        `INSERT INTO subscriptions (
          id, name, network, filter_json, sink_type, sink_config_json, enabled, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        id,
        input.name,
        input.network,
        JSON.stringify(input.filter),
        input.sinkType,
        JSON.stringify(input.sinkConfig),
        input.enabled === false ? 0 : 1,
        now,
        now,
      );
    const created = await this.getSubscription(id);
    if (!created) throw new Error("Failed to read back created subscription");
    return created;
  }

  async getSubscription(id: string): Promise<Subscription | null> {
    const row = this.db.prepare("SELECT * FROM subscriptions WHERE id = ?").get(id) as
      SubscriptionRow | undefined;
    return row ? mapSubscription(row) : null;
  }

  async listSubscriptions(network?: StellarNetwork): Promise<Subscription[]> {
    const rows = network
      ? (this.db
          .prepare("SELECT * FROM subscriptions WHERE network = ? ORDER BY created_at DESC")
          .all(network) as SubscriptionRow[])
      : (this.db
          .prepare("SELECT * FROM subscriptions ORDER BY created_at DESC")
          .all() as SubscriptionRow[]);
    return rows.map(mapSubscription);
  }

  async updateSubscription(
    id: string,
    input: UpdateSubscriptionInput,
  ): Promise<Subscription | null> {
    const existing = await this.getSubscription(id);
    if (!existing) return null;
    const now = new Date().toISOString();
    this.db
      .prepare(
        `UPDATE subscriptions SET
          name = ?, network = ?, filter_json = ?, sink_type = ?,
          sink_config_json = ?, enabled = ?, updated_at = ?
        WHERE id = ?`,
      )
      .run(
        input.name ?? existing.name,
        input.network ?? existing.network,
        JSON.stringify(input.filter ?? existing.filter),
        input.sinkType ?? existing.sinkType,
        JSON.stringify(input.sinkConfig ?? existing.sinkConfig),
        (input.enabled ?? existing.enabled) ? 1 : 0,
        now,
        id,
      );
    return this.getSubscription(id);
  }

  async deleteSubscription(id: string): Promise<boolean> {
    return this.db.prepare("DELETE FROM subscriptions WHERE id = ?").run(id).changes > 0;
  }

  async getCursor(network: StellarNetwork): Promise<NetworkCursor | null> {
    const row = this.db.prepare("SELECT * FROM cursors WHERE network = ?").get(network) as
      CursorRow | undefined;
    return row ? mapCursor(row) : null;
  }

  async setCursor(
    network: StellarNetwork,
    lastLedger: number,
    pagingToken: string | null,
  ): Promise<NetworkCursor> {
    const updatedAt = new Date().toISOString();
    this.db
      .prepare(
        `INSERT INTO cursors (network, last_ledger, paging_token, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(network) DO UPDATE SET
           last_ledger = excluded.last_ledger,
           paging_token = excluded.paging_token,
           updated_at = excluded.updated_at`,
      )
      .run(network, lastLedger, pagingToken, updatedAt);
    return { network, lastLedger, pagingToken, updatedAt };
  }

  async listCursors(): Promise<NetworkCursor[]> {
    const rows = this.db.prepare("SELECT * FROM cursors ORDER BY network ASC").all() as CursorRow[];
    return rows.map(mapCursor);
  }

  async saveEvent(event: NormalizedEvent): Promise<boolean> {
    const res = this.db
      .prepare(
        `INSERT OR IGNORE INTO events (
          id, network, ledger, ledger_closed_at, type, contract_id, tx_hash,
          topics_json, topics_xdr_json, data_json, data_xdr, in_successful_contract_call,
          enriched_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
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
        event.inSuccessfulContractCall ? 1 : 0,
        event.enriched ? JSON.stringify(event.enriched) : null,
      );
    return res.changes > 0;
  }

  async listEvents(filter: QueryEventsFilter = {}): Promise<NormalizedEvent[]> {
    const clauses: string[] = [];
    const params: unknown[] = [];

    if (filter.network) {
      clauses.push("network = ?");
      params.push(filter.network);
    }
    if (filter.contractId) {
      clauses.push("contract_id = ?");
      params.push(filter.contractId);
    }
    if (filter.startLedger !== undefined) {
      clauses.push("ledger >= ?");
      params.push(filter.startLedger);
    }
    if (filter.endLedger !== undefined) {
      clauses.push("ledger <= ?");
      params.push(filter.endLedger);
    }

    const limit = Math.min(500, Math.max(1, filter.limit ?? 50));
    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const rows = this.db
      .prepare(`SELECT * FROM events ${where} ORDER BY ledger DESC, id DESC LIMIT ?`)
      .all(...params, limit) as EventRow[];
    return rows.map(mapEvent);
  }

  async pruneEvents(maxRows: number): Promise<number> {
    const countRow = this.db.prepare("SELECT COUNT(*) AS cnt FROM events").get() as { cnt: number };
    const excess = countRow.cnt - maxRows;
    if (excess <= 0) return 0;
    const res = this.db
      .prepare(
        `DELETE FROM events WHERE id IN (
           SELECT id FROM events ORDER BY ledger ASC, id ASC LIMIT ?
         )`,
      )
      .run(excess);
    return res.changes;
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
    const res = this.db
      .prepare(
        `INSERT OR IGNORE INTO delivery_outbox (
          id, subscription_id, event_id, idempotency_key, payload_json,
          status, attempts, max_retries, next_retry_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?)`,
      )
      .run(
        id,
        input.subscriptionId,
        input.eventId,
        idempotencyKey,
        JSON.stringify(input.payload),
        input.maxRetries,
        now,
        now,
        now,
      );
    if (res.changes === 0) return null;
    const row = this.db.prepare("SELECT * FROM delivery_outbox WHERE id = ?").get(id) as OutboxRow;
    return mapOutbox(row);
  }

  async listDueDeliveries(limit = 50): Promise<DeliveryOutboxEntry[]> {
    const now = new Date().toISOString();
    const rows = this.db
      .prepare(
        `SELECT * FROM delivery_outbox
         WHERE status = 'pending' AND next_retry_at <= ?
         ORDER BY created_at ASC LIMIT ?`,
      )
      .all(now, limit) as OutboxRow[];
    return rows.map(mapOutbox);
  }

  async claimDueDeliveries(limit = 50, leaseMs = 60_000): Promise<DeliveryOutboxEntry[]> {
    const claimTx = this.db.transaction((batchLimit: number, leaseDurationMs: number) => {
      const now = Date.now();
      const nowIso = new Date(now).toISOString();
      const leaseUntilIso = new Date(now + leaseDurationMs).toISOString();
      const rows = this.db
        .prepare(
          `SELECT * FROM delivery_outbox
           WHERE status = 'pending' AND next_retry_at <= ?
           ORDER BY created_at ASC LIMIT ?`,
        )
        .all(nowIso, batchLimit) as OutboxRow[];

      const bumpStmt = this.db.prepare(
        `UPDATE delivery_outbox SET next_retry_at = ?, updated_at = ? WHERE id = ?`,
      );
      for (const row of rows) {
        bumpStmt.run(leaseUntilIso, nowIso, row.id);
      }
      return rows.map((row) =>
        mapOutbox({ ...row, next_retry_at: leaseUntilIso, updated_at: nowIso }),
      );
    });
    return claimTx(limit, leaseMs);
  }

  async withPollLock<T>(fn: () => Promise<T>): Promise<T | null> {
    return fn();
  }

  async markDelivered(id: string): Promise<void> {
    const now = new Date().toISOString();
    this.db
      .prepare(
        `UPDATE delivery_outbox
         SET status = 'delivered', attempts = attempts + 1, last_error = NULL, updated_at = ?
         WHERE id = ?`,
      )
      .run(now, id);
  }

  async markDeliveryFailure(
    id: string,
    errorMessage: string,
    backoffMs: number,
    deadLetter: boolean,
  ): Promise<void> {
    const now = Date.now();
    this.db
      .prepare(
        `UPDATE delivery_outbox
         SET status = ?, attempts = attempts + 1, last_error = ?, next_retry_at = ?, updated_at = ?
         WHERE id = ?`,
      )
      .run(
        deadLetter ? "dead_letter" : "pending",
        errorMessage,
        new Date(now + backoffMs).toISOString(),
        new Date(now).toISOString(),
        id,
      );
  }

  async listDeadLetterDeliveries(limit = 50): Promise<DeliveryOutboxEntry[]> {
    const rows = this.db
      .prepare(
        `SELECT * FROM delivery_outbox
         WHERE status = 'dead_letter'
         ORDER BY updated_at DESC LIMIT ?`,
      )
      .all(limit) as OutboxRow[];
    return rows.map(mapOutbox);
  }

  async retryDeadLetterDelivery(id: string): Promise<DeliveryOutboxEntry | null> {
    const now = new Date().toISOString();
    const res = this.db
      .prepare(
        `UPDATE delivery_outbox
         SET status = 'pending', attempts = 0, next_retry_at = ?, updated_at = ?
         WHERE id = ? AND status = 'dead_letter'`,
      )
      .run(now, now, id);
    if (res.changes === 0) return null;
    const row = this.db.prepare("SELECT * FROM delivery_outbox WHERE id = ?").get(id) as OutboxRow;
    return mapOutbox(row);
  }

  async ping(): Promise<boolean> {
    const row = this.db.prepare("SELECT 1 AS ok").get() as { ok: number } | undefined;
    return row?.ok === 1;
  }

  async close(): Promise<void> {
    this.db.close();
  }
}
