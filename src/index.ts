import { Pool } from "pg";
import { createApp } from "./api/app";
import { env } from "./config/env";
import { getRpcUrlsForNetwork } from "./config/networks";
import { EventEnricher } from "./decoder/enricher";
import { PostgresRepository } from "./db/postgres";
import { SqliteRepository } from "./db/sqlite";
import type { EventEngineRepository } from "./db/types";
import { DeliveryDispatcher } from "./delivery/dispatcher";
import { IoredisClient } from "./delivery/sinks/redisClient";
import { RpcPool } from "./rpc/pool";
import { EventStreamHub } from "./stream/hub";
import { attachWebSocketServer } from "./stream/wsServer";
import { logger } from "./utils/logger";
import { OutboxWorker } from "./worker/outbox";
import { EventPoller } from "./worker/poller";

async function createRepository(): Promise<EventEngineRepository> {
  if (env.DB_DRIVER === "postgres") {
    if (!env.DATABASE_URL) {
      throw new Error("DATABASE_URL is required when DB_DRIVER=postgres");
    }
    const pool = new Pool({ connectionString: env.DATABASE_URL });
    const repo = new PostgresRepository(pool);
    await repo.migrate();
    return repo;
  }
  return new SqliteRepository(env.SQLITE_PATH);
}

async function bootstrap(): Promise<void> {
  const repo = await createRepository();
  const rpcPool = new RpcPool({
    testnet: getRpcUrlsForNetwork("testnet", env),
    mainnet: getRpcUrlsForNetwork("mainnet", env),
    futurenet: getRpcUrlsForNetwork("futurenet", env),
  });
  const hub = new EventStreamHub();
  const enricher = new EventEnricher(rpcPool, {
    enableContractSpec: env.ENABLE_CONTRACT_SPEC_DECODING,
  });
  const redisClient = env.REDIS_URL ? new IoredisClient(env.REDIS_URL) : undefined;
  const dispatcher = new DeliveryDispatcher(repo, {
    allowPrivateWebhooks: env.ALLOW_PRIVATE_WEBHOOKS,
    webhookTimeoutMs: env.WEBHOOK_TIMEOUT_MS,
    baseBackoffMs: env.RETRY_BASE_BACKOFF_MS,
    redisClient,
    encryptionKey: env.CONFIG_ENCRYPTION_KEY,
  });
  const poller = new EventPoller(repo, rpcPool, hub, {
    intervalMs: env.POLL_INTERVAL_MS,
    maxEventsPerPoll: env.MAX_EVENTS_PER_POLL,
    maxPagesPerPoll: env.MAX_PAGES_PER_POLL,
    historyLimit: env.EVENT_HISTORY_LIMIT,
    maxDeliveryRetries: env.MAX_DELIVERY_RETRIES,
    enricher,
  });
  const outboxWorker = new OutboxWorker(dispatcher);

  const app = createApp({ config: env, repo, rpcPool, hub, poller, dispatcher, enricher });

  const server = app.listen(env.PORT, () => {
    logger.info(
      { port: env.PORT, dbDriver: env.DB_DRIVER, pollIntervalMs: env.POLL_INTERVAL_MS },
      "stellar-event-engine listening",
    );
    if (env.NODE_ENV !== "test") {
      poller.start();
      outboxWorker.start();
    }
  });
  attachWebSocketServer(server, hub, { apiKey: env.API_KEY });

  let shuttingDown = false;
  function shutdown(signal: string): void {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ signal }, "Shutting down gracefully");
    poller.stop();
    outboxWorker.stop();
    server.close(async () => {
      try {
        await redisClient?.quit();
      } catch (err) {
        logger.warn({ err }, "Error closing Redis client");
      }
      await repo.close();
      process.exit(0);
    });
  }

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

bootstrap().catch((err) => {
  logger.error({ err }, "Failed to start stellar-event-engine");
  process.exit(1);
});
