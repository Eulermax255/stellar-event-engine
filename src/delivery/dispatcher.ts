import { decryptSinkConfig } from "../security/crypto";
import type { EventEngineRepository, Subscription } from "../db/types";
import { logger } from "../utils/logger";
import { RedisSink, type RedisClientLike } from "./sinks/redis";
import { SlackSink } from "./sinks/slack";
import { WebhookSink } from "./sinks/webhook";
import type { EventSink } from "./types";

export interface DispatchSummary {
  attempted: number;
  delivered: number;
  retried: number;
  deadLettered: number;
}

export interface DeliveryDispatcherOptions {
  allowPrivateWebhooks?: boolean;
  webhookTimeoutMs?: number;
  baseBackoffMs?: number;
  customSinks?: Map<string, EventSink>;
  redisClient?: RedisClientLike;
  encryptionKey?: string;
}

function buildSink(subscription: Subscription, options: DeliveryDispatcherOptions): EventSink {
  const cfg = options.encryptionKey
    ? decryptSinkConfig(subscription.sinkConfig, options.encryptionKey)
    : subscription.sinkConfig;

  switch (subscription.sinkType) {
    case "webhook":
      return new WebhookSink({
        url: String(cfg.url ?? ""),
        secret: typeof cfg.secret === "string" ? cfg.secret : undefined,
        allowPrivate: options.allowPrivateWebhooks,
        timeoutMs: options.webhookTimeoutMs,
      });
    case "slack":
      return new SlackSink({
        webhookUrl: String(cfg.webhookUrl ?? ""),
        allowPrivate: options.allowPrivateWebhooks,
        timeoutMs: options.webhookTimeoutMs,
      });
    case "redis": {
      if (!options.redisClient) {
        throw new Error(
          "Redis sink requires REDIS_URL or a RedisClientLike registered via customSinks",
        );
      }
      return new RedisSink({
        client: options.redisClient,
        channel: String(cfg.channel ?? "soroban:events"),
        mode: cfg.mode === "stream" ? "stream" : "pubsub",
      });
    }
  }
}

export class DeliveryDispatcher {
  private readonly baseBackoffMs: number;
  private readonly customSinks: Map<string, EventSink>;

  constructor(
    private readonly repo: EventEngineRepository,
    private readonly options: DeliveryDispatcherOptions = {},
  ) {
    this.baseBackoffMs = options.baseBackoffMs ?? 5_000;
    this.customSinks = options.customSinks ?? new Map();
  }

  async flushDue(limit = 50): Promise<DispatchSummary> {
    const summary: DispatchSummary = { attempted: 0, delivered: 0, retried: 0, deadLettered: 0 };
    const due = await this.repo.claimDueDeliveries(limit);

    for (const item of due) {
      summary.attempted += 1;
      const sub = await this.repo.getSubscription(item.subscriptionId);
      if (!sub || !sub.enabled) {
        await this.repo.markDeliveryFailure(item.id, "Subscription missing or disabled", 0, true);
        summary.deadLettered += 1;
        continue;
      }

      try {
        const sink = this.customSinks.get(sub.id) ?? buildSink(sub, this.options);
        await sink.deliver({
          subscriptionId: sub.id,
          idempotencyKey: item.idempotencyKey,
          event: item.payload,
        });
        await this.repo.markDelivered(item.id);
        summary.delivered += 1;
      } catch (err) {
        const message = err instanceof Error ? err.message : "Delivery error";
        const deadLetter = item.attempts + 1 >= item.maxRetries;
        const backoffMs = this.baseBackoffMs * 2 ** item.attempts;
        await this.repo.markDeliveryFailure(item.id, message, backoffMs, deadLetter);
        if (deadLetter) {
          summary.deadLettered += 1;
          logger.error(
            { deliveryId: item.id, subscriptionId: sub.id, message },
            "Delivery dead-lettered",
          );
        } else {
          summary.retried += 1;
        }
      }
    }

    return summary;
  }
}
