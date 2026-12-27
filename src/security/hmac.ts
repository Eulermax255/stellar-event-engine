import crypto from "node:crypto";

export function signWebhookPayload(payload: string, secret: string, timestamp: string): string {
  return crypto.createHmac("sha256", secret).update(`${timestamp}.${payload}`).digest("hex");
}

/**
 * Timing-safe verification of `X-Event-Signature` (`sha256=<hex>`).
 */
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
  if (maxAgeSeconds > 0 && Math.abs(nowSec - ts) > maxAgeSeconds) {
    return false;
  }

  const provided = signatureHeader.startsWith("sha256=")
    ? signatureHeader.slice("sha256=".length)
    : signatureHeader;
  const expected = signWebhookPayload(payload, secret, timestamp);

  const a = Buffer.from(provided, "utf8");
  const b = Buffer.from(expected, "utf8");
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}
