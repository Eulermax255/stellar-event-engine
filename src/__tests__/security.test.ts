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
