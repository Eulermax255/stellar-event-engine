import { SqliteRepository } from "../db/sqlite";
import type { NormalizedEvent } from "../db/types";
import { DeliveryDispatcher } from "../delivery/dispatcher";
import { RedisSink } from "../delivery/sinks/redis";
import { SlackSink } from "../delivery/sinks/slack";
import { WebhookSink } from "../delivery/sinks/webhook";
import { EventStreamHub } from "../stream/hub";

const sampleEvent: NormalizedEvent = {
  id: "evt-1",
  network: "testnet",
  ledger: 500,
  ledgerClosedAt: "2026-12-27T00:00:00.000Z",
  type: "contract",
  contractId: "C123",
  txHash: "hash-1",
  topics: ["transfer", "G1", "G2"],
  topicsXdr: [],
  data: "1000",
  dataXdr: "",
  inSuccessfulContractCall: true,
};

describe("sinks, hub, and DeliveryDispatcher", () => {
  afterEach(() => {
    jest.restoreAllMocks();
  });

  it("delivers via webhook (HMAC) and Slack sinks", async () => {
    const fetchSpy = jest.spyOn(global, "fetch").mockResolvedValue({ ok: true } as Response);

    await new WebhookSink({
      url: "https://93.184.216.34/hook",
      secret: "shh",
      allowPrivate: true,
    }).deliver({
      subscriptionId: "sub-1",
      idempotencyKey: "sub-1:evt-1",
      event: sampleEvent,
    });
    const headers = fetchSpy.mock.calls[0]?.[1]?.headers as Record<string, string>;
    expect(headers["X-Event-Idempotency-Key"]).toBe("sub-1:evt-1");
    expect(headers["X-Event-Signature"]).toMatch(/^sha256=/);

    await new SlackSink({
      webhookUrl: "https://93.184.216.34/slack",
      allowPrivate: true,
    }).deliver({
      subscriptionId: "sub-1",
      idempotencyKey: "sub-1:evt-1",
      event: sampleEvent,
    });
    expect(fetchSpy).toHaveBeenCalledTimes(2);
  });

  it("delivers via RedisSink in pubsub and stream modes", async () => {
    const publish = jest.fn().mockResolvedValue(1);
    const xadd = jest.fn().mockResolvedValue("1-0");

    await new RedisSink({ client: { publish, xadd }, channel: "soroban:events" }).deliver({
      subscriptionId: "sub-1",
      idempotencyKey: "k-1",
      event: sampleEvent,
    });
    expect(publish).toHaveBeenCalledTimes(1);

    await new RedisSink({
      client: { publish, xadd },
      channel: "soroban:stream",
      mode: "stream",
    }).deliver({
      subscriptionId: "sub-1",
      idempotencyKey: "k-1",
      event: sampleEvent,
    });
    expect(xadd).toHaveBeenCalledTimes(1);
  });

  it("enforces idempotency and moves exhausted deliveries to DLQ", async () => {
    const repo = new SqliteRepository(":memory:");
    try {
      const sub = await repo.createSubscription({
        name: "failing-hook",
        network: "testnet",
        filter: {},
        sinkType: "webhook",
        sinkConfig: { url: "https://example.com/hook" },
      });

      expect(
        await repo.enqueueDelivery({
          subscriptionId: sub.id,
          eventId: sampleEvent.id,
          payload: sampleEvent,
          maxRetries: 2,
        }),
      ).not.toBeNull();
      // Duplicate idempotency key ignored
      expect(
        await repo.enqueueDelivery({
          subscriptionId: sub.id,
          eventId: sampleEvent.id,
          payload: sampleEvent,
          maxRetries: 2,
        }),
      ).toBeNull();

      const dispatcher = new DeliveryDispatcher(repo, {
        baseBackoffMs: 0,
        customSinks: new Map([
          [
            sub.id,
            {
              type: "webhook" as const,
              deliver: jest.fn().mockRejectedValue(new Error("502 Bad Gateway")),
            },
          ],
        ]),
      });

      expect(await dispatcher.flushDue()).toEqual({
        attempted: 1,
        delivered: 0,
        retried: 1,
        deadLettered: 0,
      });
      expect(await dispatcher.flushDue()).toEqual({
        attempted: 1,
        delivered: 0,
        retried: 0,
        deadLettered: 1,
      });
      expect(await repo.listDeadLetterDeliveries()).toHaveLength(1);
    } finally {
      await repo.close();
    }
  });

  it("publishes matching events to live stream hub subscribers", () => {
    const hub = new EventStreamHub();
    const received: string[] = [];
    const unsubscribe = hub.subscribe((ev) => received.push(ev.id), {
      network: "testnet",
      filter: { topicPattern: ["transfer", "**"] },
    });

    hub.publish(sampleEvent);
    hub.publish({ ...sampleEvent, id: "evt-2", network: "mainnet" });
    unsubscribe();
    hub.publish({ ...sampleEvent, id: "evt-3" });

    expect(received).toEqual(["evt-1"]);
  });
});
