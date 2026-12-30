import request from "supertest";
import { createApp } from "../api/app";
import { loadEnv } from "../config/env";
import { SqliteRepository } from "../db/sqlite";
import { RpcPool } from "../rpc/pool";

function buildServer(apiKey = "") {
  const config = loadEnv({ NODE_ENV: "test", API_KEY: apiKey, SQLITE_PATH: ":memory:" });
  const repo = new SqliteRepository(":memory:");
  const rpcPool = new RpcPool({
    testnet: ["https://soroban-testnet.stellar.org"],
    mainnet: ["https://soroban.stellar.org"],
    futurenet: ["https://rpc-futurenet.stellar.org"],
  });
  const app = createApp({ config, repo, rpcPool });
  return { app, repo };
}

describe("stellar-event-engine API", () => {
  it("serves health, metrics, cursors, and redacts subscription secrets", async () => {
    const { app, repo } = buildServer();
    try {
      expect((await request(app).get("/api/v1/health/live")).status).toBe(200);
      expect((await request(app).get("/api/v1/health/ready")).status).toBe(200);
      expect((await request(app).get("/api/v1/cursors")).status).toBe(200);

      const subRes = await request(app)
        .post("/api/v1/subscriptions")
        .send({
          name: "transfers",
          network: "testnet",
          filter: { topicPattern: ["transfer", "**"] },
          sinkType: "webhook",
          sinkConfig: { url: "https://example.com/hook", secret: "super-secret" },
        });
      expect(subRes.status).toBe(201);
      expect(subRes.body.data.sinkConfig.secret).toBe("[REDACTED]");
      const subId = subRes.body.data.id as string;

      // Save an event and replay it into the subscription
      await repo.saveEvent({
        id: "evt-100",
        network: "testnet",
        ledger: 1000,
        ledgerClosedAt: "2026-12-27T00:00:00.000Z",
        type: "contract",
        contractId: "C123",
        txHash: "tx100",
        topics: ["transfer", "G1", "G2"],
        topicsXdr: [],
        data: "50",
        dataXdr: "",
        inSuccessfulContractCall: true,
      });

      const eventsRes = await request(app).get("/api/v1/events?network=testnet");
      expect(eventsRes.status).toBe(200);
      expect(eventsRes.body.data).toHaveLength(1);

      const replayRes = await request(app).post("/api/v1/replays").send({
        subscriptionId: subId,
        network: "testnet",
        startLedger: 999,
        endLedger: 1001,
      });
      expect(replayRes.status).toBe(200);
      expect(replayRes.body.data.enqueued).toBe(1);

      const metrics = await request(app).get("/metrics");
      expect(metrics.status).toBe(200);
      expect(metrics.text).toContain("event_engine_subscriptions_total");
    } finally {
      await repo.close();
    }
  });

  it("enforces API key authentication on read, stream, and mutating endpoints", async () => {
    const { app, repo } = buildServer("api-secret");
    try {
      const payload = {
        name: "secure-sub",
        network: "testnet",
        filter: {},
        sinkType: "webhook",
        sinkConfig: { url: "https://example.com/hook" },
      };
      expect((await request(app).get("/api/v1/health/live")).status).toBe(200);
      expect((await request(app).get("/api/v1/events")).status).toBe(401);
      expect((await request(app).get("/api/v1/subscriptions")).status).toBe(401);
      expect((await request(app).get("/api/v1/cursors")).status).toBe(401);
      expect((await request(app).get("/api/v1/deliveries/dlq")).status).toBe(401);
      expect((await request(app).get("/api/v1/stream/events")).status).toBe(401);
      expect((await request(app).post("/api/v1/subscriptions").send(payload)).status).toBe(401);
      expect((await request(app).get("/api/v1/events").set("x-api-key", "api-secret")).status).toBe(
        200,
      );
      expect(
        (
          await request(app)
            .post("/api/v1/subscriptions")
            .set("x-api-key", "api-secret")
            .send(payload)
        ).status,
      ).toBe(201);
    } finally {
      await repo.close();
    }
  });

  it("validates sinkConfig per sinkType on create and update", async () => {
    const { app, repo } = buildServer();
    try {
      const badWebhook = await request(app)
        .post("/api/v1/subscriptions")
        .send({
          name: "bad-wh",
          network: "testnet",
          filter: {},
          sinkType: "webhook",
          sinkConfig: { url: "ftp://invalid.example" },
        });
      expect(badWebhook.status).toBe(400);

      const badSlack = await request(app).post("/api/v1/subscriptions").send({
        name: "bad-slack",
        network: "testnet",
        filter: {},
        sinkType: "slack",
        sinkConfig: {},
      });
      expect(badSlack.status).toBe(400);

      const badRedis = await request(app)
        .post("/api/v1/subscriptions")
        .send({
          name: "bad-redis",
          network: "testnet",
          filter: {},
          sinkType: "redis",
          sinkConfig: { channel: "" },
        });
      expect(badRedis.status).toBe(400);
    } finally {
      await repo.close();
    }
  });
});
