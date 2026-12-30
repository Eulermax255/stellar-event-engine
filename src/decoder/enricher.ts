import { contract } from "@stellar/stellar-sdk";
import type { StellarNetwork } from "../config/networks";
import type { EnrichedEvent, NormalizedEvent } from "../db/types";
import type { RpcPool } from "../rpc/pool";
import { logger } from "../utils/logger";
import { toJsonSafe } from "./scval";

export interface Sep11AssetInfo {
  raw: string;
  code: string;
  issuer: string | null;
}

export function parseSep11Asset(raw: unknown): Sep11AssetInfo | undefined {
  if (typeof raw !== "string" || raw.length === 0) return undefined;
  if (raw === "native") {
    return { raw: "native", code: "XLM", issuer: null };
  }
  const idx = raw.indexOf(":");
  if (idx > 0 && idx < raw.length - 1) {
    return {
      raw,
      code: raw.slice(0, idx),
      issuer: raw.slice(idx + 1),
    };
  }
  return undefined;
}

function extractAmountFields(data: unknown): Record<string, unknown> {
  if (data !== null && typeof data === "object" && !Array.isArray(data)) {
    const record = data as Record<string, unknown>;
    const fields: Record<string, unknown> = { ...record };
    if ("amount" in record) fields.amount = record.amount;
    if ("to_muxed_id" in record) fields.toMuxedId = record.to_muxed_id;
    return fields;
  }
  return { amount: data };
}

/**
 * Decode standard SEP-41 token and Stellar Asset Contract (SAC) events.
 */
export function decodeSep41Event(topics: unknown[], data: unknown): EnrichedEvent | null {
  const eventName = typeof topics[0] === "string" ? topics[0] : null;
  if (!eventName) return null;

  switch (eventName) {
    case "transfer": {
      if (topics.length < 3) return null;
      const asset = parseSep11Asset(topics[3]);
      return {
        standard: "sep41",
        eventName: "transfer",
        ...(asset ? { asset } : {}),
        fields: {
          from: topics[1],
          to: topics[2],
          ...extractAmountFields(data),
        },
      };
    }
    case "mint": {
      if (topics.length < 2) return null;
      // SAC mint: ["mint", admin, to, asset] or ["mint", to, asset]
      const hasAdmin = topics.length >= 4 || (topics.length === 3 && !parseSep11Asset(topics[2]));
      const admin = hasAdmin ? topics[1] : undefined;
      const to = hasAdmin ? topics[2] : topics[1];
      const asset = parseSep11Asset(hasAdmin ? topics[3] : topics[2]);
      return {
        standard: "sep41",
        eventName: "mint",
        ...(asset ? { asset } : {}),
        fields: {
          ...(admin !== undefined ? { admin } : {}),
          to,
          ...extractAmountFields(data),
        },
      };
    }
    case "burn": {
      if (topics.length < 2) return null;
      const asset = parseSep11Asset(topics[2]);
      return {
        standard: "sep41",
        eventName: "burn",
        ...(asset ? { asset } : {}),
        fields: {
          from: topics[1],
          ...extractAmountFields(data),
        },
      };
    }
    case "clawback": {
      if (topics.length < 3) return null;
      const asset = parseSep11Asset(topics[3]);
      return {
        standard: "sep41",
        eventName: "clawback",
        ...(asset ? { asset } : {}),
        fields: {
          admin: topics[1],
          from: topics[2],
          ...extractAmountFields(data),
        },
      };
    }
    case "approve": {
      if (topics.length < 3) return null;
      const asset = parseSep11Asset(topics[3]);
      let fields: Record<string, unknown>;
      if (Array.isArray(data) && data.length >= 2) {
        fields = {
          from: topics[1],
          spender: topics[2],
          amount: data[0],
          expirationLedger: data[1],
        };
      } else if (data !== null && typeof data === "object" && !Array.isArray(data)) {
        const obj = data as Record<string, unknown>;
        fields = {
          from: topics[1],
          spender: topics[2],
          amount: obj.amount,
          expirationLedger: obj.expiration_ledger ?? obj.expirationLedger,
        };
      } else {
        fields = { from: topics[1], spender: topics[2], data };
      }
      return {
        standard: "sep41",
        eventName: "approve",
        ...(asset ? { asset } : {}),
        fields,
      };
    }
    case "set_admin": {
      if (topics.length < 2) return null;
      const asset = parseSep11Asset(topics[2]);
      return {
        standard: "sep41",
        eventName: "set_admin",
        ...(asset ? { asset } : {}),
        fields: {
          admin: topics[1],
          newAdmin: data,
        },
      };
    }
    case "set_authorized": {
      if (topics.length < 3) return null;
      const asset = parseSep11Asset(topics[3]);
      return {
        standard: "sep41",
        eventName: "set_authorized",
        ...(asset ? { asset } : {}),
        fields: {
          admin: topics[1],
          id: topics[2],
          authorize: data,
        },
      };
    }
    default:
      return null;
  }
}

interface CacheEntry {
  spec: contract.Spec | null;
  expiresAt: number;
}

export interface ContractSpecCacheOptions {
  maxEntries?: number;
  positiveTtlMs?: number;
  negativeTtlMs?: number;
}

/**
 * Bounded LRU-like TTL cache for Soroban contract WASM ABI specs.
 */
export class ContractSpecCache {
  private readonly cache = new Map<string, CacheEntry>();
  private readonly inFlight = new Map<string, Promise<contract.Spec | null>>();
  private readonly maxEntries: number;
  private readonly positiveTtlMs: number;
  private readonly negativeTtlMs: number;

  constructor(
    private readonly rpcPool: RpcPool,
    options: ContractSpecCacheOptions = {},
  ) {
    this.maxEntries = options.maxEntries ?? 256;
    this.positiveTtlMs = options.positiveTtlMs ?? 60 * 60 * 1000;
    this.negativeTtlMs = options.negativeTtlMs ?? 5 * 60 * 1000;
  }

  async getSpec(network: StellarNetwork, contractId: string): Promise<contract.Spec | null> {
    const key = `${network}:${contractId}`;
    const now = Date.now();
    const cached = this.cache.get(key);
    if (cached && cached.expiresAt > now) {
      return cached.spec;
    }

    const pending = this.inFlight.get(key);
    if (pending) return pending;

    const loadPromise = this.loadSpec(network, contractId, key);
    this.inFlight.set(key, loadPromise);
    try {
      return await loadPromise;
    } finally {
      this.inFlight.delete(key);
    }
  }

  private async loadSpec(
    network: StellarNetwork,
    contractId: string,
    key: string,
  ): Promise<contract.Spec | null> {
    try {
      const wasm = await this.rpcPool.execute(network, (server) =>
        server.getContractWasmByContractId(contractId),
      );
      const spec = contract.Spec.fromWasm(wasm);
      this.set(key, spec, this.positiveTtlMs);
      return spec;
    } catch (err) {
      logger.debug({ err, network, contractId }, "Contract WASM spec unavailable");
      this.set(key, null, this.negativeTtlMs);
      return null;
    }
  }

  private set(key: string, spec: contract.Spec | null, ttlMs: number): void {
    if (this.cache.size >= this.maxEntries && !this.cache.has(key)) {
      const oldestKey = this.cache.keys().next().value;
      if (oldestKey !== undefined) {
        this.cache.delete(oldestKey);
      }
    }
    this.cache.set(key, { spec, expiresAt: Date.now() + ttlMs });
  }
}

export interface EventEnricherOptions {
  enableContractSpec?: boolean;
  specCache?: ContractSpecCache;
}

export class EventEnricher {
  private readonly enableContractSpec: boolean;
  private readonly specCache: ContractSpecCache;

  constructor(rpcPool: RpcPool, options: EventEnricherOptions = {}) {
    this.enableContractSpec = options.enableContractSpec ?? true;
    this.specCache = options.specCache ?? new ContractSpecCache(rpcPool);
  }

  async enrich(event: NormalizedEvent): Promise<EnrichedEvent | null> {
    const sep41 = decodeSep41Event(event.topics, event.data);
    if (sep41) return sep41;

    if (
      !this.enableContractSpec ||
      !event.contractId ||
      event.topicsXdr.length === 0 ||
      !event.dataXdr
    ) {
      return null;
    }

    try {
      const spec = await this.specCache.getSpec(event.network, event.contractId);
      if (!spec) return null;
      const parsed = spec.parseEvent(event.topicsXdr, event.dataXdr);
      if (!parsed) return null;

      return {
        standard: "contract_spec",
        eventName: parsed.name,
        fields: toJsonSafe(parsed.data) as Record<string, unknown>,
      };
    } catch (err) {
      logger.debug({ err, eventId: event.id }, "Contract spec event parsing failed");
      return null;
    }
  }
}
