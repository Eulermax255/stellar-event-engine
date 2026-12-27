import type { EventDeliveryContext, EventSink } from "../types";

export interface RedisClientLike {
  publish(channel: string, message: string): Promise<number>;
  xadd?(stream: string, id: string, ...args: string[]): Promise<string | null>;
}

export interface RedisSinkConfig {
  client: RedisClientLike;
  channel: string;
  mode?: "pubsub" | "stream";
}

/**
 * Pluggable Redis Pub/Sub or Streams sink (accepts any ioredis-compatible client).
 */
export class RedisSink implements EventSink {
  readonly type = "redis" as const;

  constructor(private readonly config: RedisSinkConfig) {}

  async deliver(context: EventDeliveryContext): Promise<void> {
    const payload = JSON.stringify({
      idempotencyKey: context.idempotencyKey,
      subscriptionId: context.subscriptionId,
      event: context.event,
    });

    if (this.config.mode === "stream") {
      if (!this.config.client.xadd) {
        throw new Error("Redis client does not implement xadd() for stream mode");
      }
      await this.config.client.xadd(
        this.config.channel,
        "*",
        "eventId",
        context.event.id,
        "payload",
        payload,
      );
      return;
    }

    await this.config.client.publish(this.config.channel, payload);
  }
}
