import { Address, nativeToScVal, StrKey, type rpc } from "@stellar/stellar-sdk";
import type { EventFilter, Subscription } from "../db/types";

const MAX_RPC_FILTERS = 5;
const MAX_RPC_CONTRACTS_PER_FILTER = 5;
const SYMBOL_RE = /^[A-Za-z0-9_]{1,32}$/;

function encodeTopicSegment(segment: string): string {
  if (segment === "*" || segment === "**") return segment;
  if (StrKey.isValidEd25519PublicKey(segment) || StrKey.isValidContract(segment)) {
    return Address.fromString(segment).toScVal().toXDR("base64");
  }
  if (SYMBOL_RE.test(segment)) {
    return nativeToScVal(segment, { type: "symbol" }).toXDR("base64");
  }
  // Fall back to wildcard at RPC level; local matcher enforces exact match.
  return "*";
}

function toRpcFilter(filter: EventFilter): rpc.Api.EventFilter | null {
  const hasContracts = Boolean(filter.contractIds && filter.contractIds.length > 0);
  const hasTopics = Boolean(filter.topicPattern && filter.topicPattern.length > 0);
  const hasType = filter.eventType === "contract" || filter.eventType === "system";

  if (!hasContracts && !hasTopics && !hasType) {
    return null;
  }
  if (filter.contractIds && filter.contractIds.length > MAX_RPC_CONTRACTS_PER_FILTER) {
    return null;
  }

  const rpcFilter: rpc.Api.EventFilter = {};
  if (hasType && (filter.eventType === "contract" || filter.eventType === "system")) {
    rpcFilter.type = filter.eventType;
  }
  if (hasContracts && filter.contractIds) {
    rpcFilter.contractIds = filter.contractIds;
  }
  if (hasTopics && filter.topicPattern) {
    rpcFilter.topics = [filter.topicPattern.map(encodeTopicSegment)];
  }
  return rpcFilter;
}

/**
 * Compile enabled subscriptions into Soroban RPC `getEvents` filters.
 * Returns `[]` (unfiltered) if any listener requires all events or if RPC filter limits are exceeded.
 */
export function buildRpcEventFilters(
  subs: Subscription[],
  requireUnfiltered = false,
): rpc.Api.EventFilter[] {
  if (requireUnfiltered || subs.length === 0 || subs.length > MAX_RPC_FILTERS) {
    return [];
  }

  const compiled: rpc.Api.EventFilter[] = [];
  for (const sub of subs) {
    const f = toRpcFilter(sub.filter);
    if (!f) {
      return [];
    }
    compiled.push(f);
  }
  return compiled;
}

const EXPIRED_CURSOR_RE =
  /startLedger must be within|ledger range|cursor.*not found|outside.*retention|oldestLedger|invalid cursor/i;

export function isExpiredCursorError(err: unknown): boolean {
  const message = err instanceof Error ? err.message : String(err);
  return EXPIRED_CURSOR_RE.test(message);
}
