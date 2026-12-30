import Redis from "ioredis";
import type { RedisClientLike } from "./redis";

/**
 * Production Redis client backed by `ioredis` with connection pooling,
 * automatic reconnects, TLS (`rediss://`), and ACL auth support.
 */
export class IoredisClient implements RedisClientLike {
  private readonly client: Redis;

  constructor(redisUrl: string) {
    this.client = new Redis(redisUrl, {
      maxRetriesPerRequest: 3,
      lazyConnect: true,
    });
  }

  async publish(channel: string, message: string): Promise<number> {
    return this.client.publish(channel, message);
  }

  async xadd(stream: string, id: string, ...args: string[]): Promise<string | null> {
    return this.client.xadd(stream, id, ...args);
  }

  async quit(): Promise<void> {
    if (this.client.status !== "wait") {
      await this.client.quit();
    } else {
      this.client.disconnect();
    }
  }
}

export { IoredisClient as RespRedisClient };
