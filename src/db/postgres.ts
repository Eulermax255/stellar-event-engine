import crypto from "node:crypto";
import type { StellarNetwork } from "../config/networks";
import type {
  CreateSubscriptionInput,
  EventFilter,
  NetworkCursor,
  NormalizedEvent,
  Subscription,
} from "./types";

export interface PgQueryResult<R = Record<string, unknown>> {
  rows: R[];
  rowCount: number | null;
}

export interface PgPoolLike {
  query<R = Record<string, unknown>>(text: string, values?: unknown[]): Promise<PgQueryResult<R>>;
  end(): Promise<void>;
}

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
  in_successful_contract_call BOOLEAN NOT NULL DEFAULT TRUE
);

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
`;

/**
 * Async PostgreSQL repository adapter for multi-replica deployments.
 */
export class PostgresRepository {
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

  async listSubscriptions(network?: StellarNetwork): Promise<Subscription[]> {
    const res = network
      ? await this.pool.query<Record<string, unknown>>(
          "SELECT * FROM subscriptions WHERE network = $1 ORDER BY created_at DESC",
          [network],
        )
      : await this.pool.query<Record<string, unknown>>(
          "SELECT * FROM subscriptions ORDER BY created_at DESC",
        );
    return res.rows.map((row) => ({
      id: String(row.id),
      name: String(row.name),
      network: row.network as StellarNetwork,
      filter: row.filter_json as EventFilter,
      sinkType: row.sink_type as Subscription["sinkType"],
      sinkConfig: row.sink_config_json as Record<string, unknown>,
      enabled: Boolean(row.enabled),
      createdAt: new Date(String(row.created_at)).toISOString(),
      updatedAt: new Date(String(row.updated_at)).toISOString(),
    }));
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

  async saveEvent(event: NormalizedEvent): Promise<boolean> {
    const res = await this.pool.query(
      `INSERT INTO events (
        id, network, ledger, ledger_closed_at, type, contract_id, tx_hash,
        topics_json, topics_xdr_json, data_json, data_xdr, in_successful_contract_call
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,$10::jsonb,$11,$12)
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
      ],
    );
    return (res.rowCount ?? 0) > 0;
  }

  async ping(): Promise<boolean> {
    const res = await this.pool.query<{ ok: number }>("SELECT 1 AS ok");
    return Number(res.rows[0]?.ok) === 1;
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
