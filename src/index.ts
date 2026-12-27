import { createApp } from "./api/app";
import { env } from "./config/env";
import { getRpcUrlsForNetwork } from "./config/networks";
import { SqliteRepository } from "./db/sqlite";
import { DeliveryDispatcher } from "./delivery/dispatcher";
import { RespRedisClient } from "./delivery/sinks/redisClient";
import { RpcPool } from "./rpc/pool";
import { EventStreamHub } from "./stream/hub";
import { attachWebSocketServer } from "./stream/wsServer";
import { logger } from "./utils/logger";
import { OutboxWorker } from "./worker/outbox";
import { EventPoller } from "./worker/poller";

if (env.DB_DRIVER === "postgres") {
  logger.error(
    "DB_DRIVER=postgres is not yet wired into the default synchronous bootstrap. Use DB_DRIVER=sqlite, or integrate the async PostgresRepository from src/db/postgres.ts directly.",
  );
  process.exit(1);
}

const repo = new SqliteRepository(env.SQLITE_PATH);
const rpcPool = new RpcPool({
  testnet: getRpcUrlsForNetwork("testnet", env),
  mainnet: getRpcUrlsForNetwork("mainnet", env),
  futurenet: getRpcUrlsForNetwork("futurenet", env),
});
const hub = new EventStreamHub();
const redisClient = env.REDIS_URL ? new RespRedisClient(env.REDIS_URL) : undefined;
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
  historyLimit: env.EVENT_HISTORY_LIMIT,
  maxDeliveryRetries: env.MAX_DELIVERY_RETRIES,
});
const outboxWorker = new OutboxWorker(dispatcher);

const app = createApp({ config: env, repo, rpcPool, hub, poller, dispatcher });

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
attachWebSocketServer(server, hub);

function shutdown(signal: string): void {
  logger.info({ signal }, "Shutting down gracefully");
  poller.stop();
  outboxWorker.stop();
  server.close(() => {
    repo.close();
    process.exit(0);
  });
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
