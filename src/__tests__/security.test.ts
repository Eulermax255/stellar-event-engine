import type { Request, Response } from "express";
import { createRateLimiter } from "../api/middleware";
import { signWebhookPayload, verifyWebhookSignature } from "../security/hmac";
import { assertSafeWebhookUrl, isPrivateIp } from "../security/ssrf";

describe("HMAC signing and verification", () => {
  it("verifies valid signatures and rejects tampered or stale ones", () => {
    const payload = '{"event":"transfer"}';
    const secret = "whsec_test";
    const ts = Math.floor(Date.now() / 1000).toString();
    const sig = `sha256=${signWebhookPayload(payload, secret, ts)}`;

    expect(verifyWebhookSignature(payload, secret, ts, sig)).toBe(true);
    expect(verifyWebhookSignature('{"event":"tampered"}', secret, ts, sig)).toBe(false);

    const oldTs = String(Math.floor(Date.now() / 1000) - 600);
    const oldSig = `sha256=${signWebhookPayload(payload, secret, oldTs)}`;
    expect(verifyWebhookSignature(payload, secret, oldTs, oldSig, 300)).toBe(false);
  });
});

describe("SSRF guard", () => {
  it("classifies private and metadata IP ranges", () => {
    expect(isPrivateIp("127.0.0.1")).toBe(true);
    expect(isPrivateIp("10.0.0.5")).toBe(true);
    expect(isPrivateIp("169.254.169.254")).toBe(true);
    expect(isPrivateIp("192.168.1.1")).toBe(true);
    expect(isPrivateIp("::1")).toBe(true);
    expect(isPrivateIp("93.184.216.34")).toBe(false);
  });

  it("blocks localhost and private IPs unless allowPrivate is enabled", async () => {
    await expect(assertSafeWebhookUrl("http://localhost:8080/hook")).rejects.toThrow("localhost");
    await expect(assertSafeWebhookUrl("http://127.0.0.1/hook")).rejects.toThrow("private IP");
    await expect(assertSafeWebhookUrl("http://169.254.169.254/latest")).rejects.toThrow(
      "private IP",
    );
    await expect(assertSafeWebhookUrl("ftp://example.com/hook")).rejects.toThrow("protocol");
    await expect(assertSafeWebhookUrl("http://localhost:8080/hook", true)).resolves.toBeInstanceOf(
      URL,
    );
  });
});

describe("Rate limiter", () => {
  it("enforces request limits and evicts old buckets when maxEntries is reached", () => {
    const limiter = createRateLimiter({ windowMs: 60_000, maxRequests: 2, maxEntries: 2 });
    const makeRes = () => {
      const headers = new Map<string, string>();
      let statusCode = 200;
      return {
        setHeader: (k: string, v: string) => headers.set(k, v),
        status: (code: number) => {
          statusCode = code;
          return { json: () => undefined };
        },
        get statusCode() {
          return statusCode;
        },
      } as unknown as Response & { statusCode: number };
    };

    const next = jest.fn();
    const makeReq = (ip: string) => ({ path: "/api/v1/events", ip, socket: {} }) as Request;

    limiter(makeReq("1.1.1.1"), makeRes(), next);
    limiter(makeReq("1.1.1.1"), makeRes(), next);
    const blockedRes = makeRes();
    limiter(makeReq("1.1.1.1"), blockedRes, next);
    expect(blockedRes.statusCode).toBe(429);
    expect(next).toHaveBeenCalledTimes(2);

    // Inserting two more distinct IPs evicts 1.1.1.1 due to maxEntries=2
    limiter(makeReq("2.2.2.2"), makeRes(), next);
    limiter(makeReq("3.3.3.3"), makeRes(), next);
    limiter(makeReq("1.1.1.1"), makeRes(), next);
    expect(next).toHaveBeenCalledTimes(5);
  });
});
