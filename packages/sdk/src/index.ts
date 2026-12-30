import crypto from "node:crypto";

export type StellarNetwork = "testnet" | "mainnet" | "futurenet";
export type SinkType = "webhook" | "slack" | "redis";

export interface EventEngineClientOptions {
  baseUrl?: string;
  apiKey?: string;
}

export interface EventFilter {
  contractIds?: string[];
  eventType?: "contract" | "system" | "diagnostic" | "all";
  topicPattern?: string[];
}

export interface Subscription {
  id: string;
  name: string;
  network: StellarNetwork;
  filter: EventFilter;
  sinkType: SinkType;
  sinkConfig: Record<string, unknown>;
  enabled: boolean;
}

export function verifyWebhookSignature(
  payload: string,
  secret: string,
  timestamp: string,
  signatureHeader: string,
  maxAgeSeconds = 300,
): boolean {
  const ts = Number(timestamp);
  if (!Number.isFinite(ts)) return false;
  const nowSec = Math.floor(Date.now() / 1000);
  if (maxAgeSeconds > 0 && Math.abs(nowSec - ts) > maxAgeSeconds) return false;

  const provided = signatureHeader.startsWith("sha256=")
    ? signatureHeader.slice("sha256=".length)
    : signatureHeader;
  const expected = crypto
    .createHmac("sha256", secret)
    .update(`${timestamp}.${payload}`)
    .digest("hex");

  const a = Buffer.from(provided, "utf8");
  const b = Buffer.from(expected, "utf8");
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

export class StellarEventEngineClient {
  private readonly baseUrl: string;
  private readonly apiKey?: string;

  constructor(options: EventEngineClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "http://localhost:3020").replace(/\/+$/, "");
    this.apiKey = options.apiKey;
  }

  private async request<T>(path: string, init: RequestInit = {}): Promise<T> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (this.apiKey) headers["x-api-key"] = this.apiKey;
    const res = await fetch(`${this.baseUrl}${path}`, { ...init, headers });
    const body = (await res.json()) as { data?: T; error?: string };
    if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
    return (body.data ?? body) as T;
  }

  listSubscriptions(network?: StellarNetwork): Promise<Subscription[]> {
    const qs = network ? `?network=${encodeURIComponent(network)}` : "";
    return this.request<Subscription[]>(`/api/v1/subscriptions${qs}`);
  }

  createSubscription(input: Omit<Subscription, "id">): Promise<Subscription> {
    return this.request<Subscription>("/api/v1/subscriptions", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }

  listEvents(params: { network?: StellarNetwork; contractId?: string; limit?: number } = {}) {
    const qs = new URLSearchParams();
    if (params.network) qs.set("network", params.network);
    if (params.contractId) qs.set("contractId", params.contractId);
    if (params.limit) qs.set("limit", String(params.limit));
    const q = qs.toString();
    return this.request<Array<Record<string, unknown>>>(`/api/v1/events${q ? `?${q}` : ""}`);
  }

  replay(input: {
    subscriptionId: string;
    network: StellarNetwork;
    startLedger: number;
    endLedger?: number;
    source?: "local" | "rpc" | "archive";
  }) {
    return this.request<{ scanned: number; enqueued: number; ingested?: number; pages?: number }>(
      "/api/v1/replays",
      {
        method: "POST",
        body: JSON.stringify(input),
      },
    );
  }

  backfill(input: {
    network: StellarNetwork;
    startLedger: number;
    endLedger: number;
    subscriptionId?: string;
    contractIds?: string[];
    source?: "rpc" | "archive";
    limit?: number;
  }) {
    return this.request<{
      source: "rpc" | "archive";
      scanned: number;
      ingested: number;
      enqueued: number;
      pages: number;
    }>("/api/v1/backfills", {
      method: "POST",
      body: JSON.stringify(input),
    });
  }
}
