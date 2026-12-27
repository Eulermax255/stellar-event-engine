import { scValToNative, xdr } from "@stellar/stellar-sdk";

/**
 * Recursively convert BigInt / Uint8Array / Map / Set values returned by
 * `scValToNative` into deterministic JSON-safe values.
 */
export function toJsonSafe(value: unknown): unknown {
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return Buffer.from(value).toString("base64");
  }
  if (Array.isArray(value)) {
    return value.map(toJsonSafe);
  }
  if (value instanceof Map) {
    const obj: Record<string, unknown> = {};
    for (const [k, v] of value.entries()) {
      obj[String(toJsonSafe(k))] = toJsonSafe(v);
    }
    return obj;
  }
  if (value instanceof Set) {
    return Array.from(value).map(toJsonSafe);
  }
  if (value !== null && typeof value === "object") {
    const obj: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      obj[k] = toJsonSafe(v);
    }
    return obj;
  }
  return value;
}

export function decodeScVal(scVal: xdr.ScVal): unknown {
  try {
    return toJsonSafe(scValToNative(scVal));
  } catch {
    return { _rawXdr: scVal.toXDR("base64") };
  }
}

export function decodeScValXdr(base64Xdr: string): unknown {
  const scVal = xdr.ScVal.fromXDR(base64Xdr, "base64");
  return decodeScVal(scVal);
}
