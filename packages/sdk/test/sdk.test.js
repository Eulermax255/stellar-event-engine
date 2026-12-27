const assert = require("node:assert/strict");
const crypto = require("node:crypto");
const { describe, it } = require("node:test");
const { StellarEventEngineClient, verifyWebhookSignature } = require("../dist/index.js");

describe("TypeScript SDK", () => {
  it("verifies valid HMAC webhook signatures and rejects tampered/stale payloads", () => {
    const payload = '{"event":"transfer"}';
    const secret = "whsec_sdk_test";
    const ts = Math.floor(Date.now() / 1000).toString();
    const digest = crypto.createHmac("sha256", secret).update(`${ts}.${payload}`).digest("hex");
    const sig = `sha256=${digest}`;

    assert.equal(verifyWebhookSignature(payload, secret, ts, sig), true);
    assert.equal(verifyWebhookSignature('{"event":"tampered"}', secret, ts, sig), false);

    const oldTs = String(Math.floor(Date.now() / 1000) - 600);
    const oldDigest = crypto
      .createHmac("sha256", secret)
      .update(`${oldTs}.${payload}`)
      .digest("hex");
    assert.equal(verifyWebhookSignature(payload, secret, oldTs, `sha256=${oldDigest}`, 300), false);
  });

  it("constructs client requests cleanly", async () => {
    const origFetch = global.fetch;
    global.fetch = async (url, init) => {
      assert.equal(url, "http://localhost:3020/api/v1/subscriptions?network=testnet");
      assert.equal(init.headers["x-api-key"], "k1");
      return {
        ok: true,
        json: async () => ({ data: [{ id: "s1", name: "test" }] }),
      };
    };
    try {
      const client = new StellarEventEngineClient({ apiKey: "k1" });
      const subs = await client.listSubscriptions("testnet");
      assert.equal(subs.length, 1);
      assert.equal(subs[0].id, "s1");
    } finally {
      global.fetch = origFetch;
    }
  });
});
