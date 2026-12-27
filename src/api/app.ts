import crypto from "node:crypto";
import cors from "cors";
import express, { type NextFunction, type Request, type Response } from "express";
import helmet from "helmet";
import pinoHttp from "pino-http";
import client from "prom-client";
import { z } from "zod";
import type { EnvConfig } from "../config/env";
import type { EventEngineRepository } from "../db/types";
import { DeliveryDispatcher } from "../delivery/dispatcher";
import { matchesEventFilter } from "../matcher/filter";
import type { RpcPool } from "../rpc/pool";
import { encryptSinkConfig } from "../security/crypto";
import { EventStreamHub } from "../stream/hub";
import { logger } from "../utils/logger";
import { EventPoller } from "../worker/poller";
import { createRateLimiter, requestIdMiddleware } from "./middleware";

const networkSchema = z.enum(["testnet", "mainnet", "futurenet"]);
const eventTypeSchema = z.enum(["contract", "system", "diagnostic", "all"]);
const sinkTypeSchema = z.enum(["webhook", "slack", "redis"]);

const filterSchema = z
  .object({
    contractIds: z.array(z.string().min(1)).optional(),
    eventType: eventTypeSchema.optional(),
    topicPattern: z.array(z.string()).optional(),
  })
  .strict();

const createSubSchema = z
  .object({
    name: z.string().trim().min(1).max(120),
    network: networkSchema,
    filter: filterSchema.default({}),
    sinkType: sinkTypeSchema,
    sinkConfig: z.record(z.string(), z.unknown()),
    enabled: z.boolean().optional(),
  })
  .strict();

const updateSubSchema = z
  .object({
    name: z.string().trim().min(1).max(120).optional(),
    network: networkSchema.optional(),
    filter: filterSchema.optional(),
    sinkType: sinkTypeSchema.optional(),
    sinkConfig: z.record(z.string(), z.unknown()).optional(),
    enabled: z.boolean().optional(),
  })
  .strict();

const replaySchema = z
  .object({
    subscriptionId: z.string().uuid(),
    network: networkSchema,
    startLedger: z.number().int().positive(),
    endLedger: z.number().int().positive().optional(),
    limit: z.number().int().min(1).max(500).optional(),
  })
  .strict();

function redactSinkConfig(config: Record<string, unknown>): Record<string, unknown> {
  const redacted: Record<string, unknown> = { ...config };
  for (const key of ["secret", "password", "token"]) {
    if (key in redacted && redacted[key]) {
      redacted[key] = "[REDACTED]";
    }
  }
  return redacted;
}

function safeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

export interface AppDependencies {
  config: EnvConfig;
  repo: EventEngineRepository;
  rpcPool: RpcPool;
  hub?: EventStreamHub;
  poller?: EventPoller;
  dispatcher?: DeliveryDispatcher;
}

export function createApp({
  config,
  repo,
  rpcPool,
  hub,
  poller,
  dispatcher,
}: AppDependencies): express.Express {
  const activeHub = hub ?? new EventStreamHub();
  const activeDispatcher =
    dispatcher ??
    new DeliveryDispatcher(repo, {
      allowPrivateWebhooks: config.ALLOW_PRIVATE_WEBHOOKS,
      webhookTimeoutMs: config.WEBHOOK_TIMEOUT_MS,
      baseBackoffMs: config.RETRY_BASE_BACKOFF_MS,
      encryptionKey: config.CONFIG_ENCRYPTION_KEY,
    });
  const activePoller =
    poller ??
    new EventPoller(repo, rpcPool, activeHub, {
      intervalMs: config.POLL_INTERVAL_MS,
      maxEventsPerPoll: config.MAX_EVENTS_PER_POLL,
      historyLimit: config.EVENT_HISTORY_LIMIT,
      maxDeliveryRetries: config.MAX_DELIVERY_RETRIES,
    });

  const app = express();
  const registry = new client.Registry();
  client.collectDefaultMetrics({ register: registry });

  const subsGauge = new client.Gauge({
    name: "event_engine_subscriptions_total",
    help: "Number of event subscriptions by network and sink type",
    labelNames: ["network", "sink_type"] as const,
    registers: [registry],
  });

  const dlqGauge = new client.Gauge({
    name: "event_engine_dlq_total",
    help: "Current number of dead-lettered event deliveries",
    registers: [registry],
  });

  const sseSubscribersGauge = new client.Gauge({
    name: "event_engine_stream_subscribers",
    help: "Active live SSE/WS event stream subscribers",
    registers: [registry],
  });

  app.disable("x-powered-by");
  app.use(requestIdMiddleware);
  app.use(helmet());
  app.use(cors());
  app.use(
    createRateLimiter({
      windowMs: config.RATE_LIMIT_WINDOW_MS,
      maxRequests: config.RATE_LIMIT_MAX_REQUESTS,
    }),
  );
  app.use(express.json({ limit: "256kb" }));
  app.use(
    pinoHttp({
      logger,
      autoLogging: config.NODE_ENV !== "test",
    }),
  );

  const requireApiKey = (req: Request, res: Response, next: NextFunction): void => {
    if (!config.API_KEY) {
      next();
      return;
    }
    const headerKey = req.header("x-api-key") ?? "";
    if (!headerKey || !safeEqual(headerKey, config.API_KEY)) {
      res.status(401).json({ success: false, error: "Unauthorized" });
      return;
    }
    next();
  };

  // Health & observability
  app.get("/api/v1/health/live", (_req, res) => {
    res.json({ status: "ok", timestamp: new Date().toISOString() });
  });

  app.get("/api/v1/health/ready", (_req, res) => {
    const dbOk = repo.ping();
    res.status(dbOk ? 200 : 503).json({
      status: dbOk ? "ready" : "degraded",
      checks: { database: dbOk ? "ok" : "error" },
      timestamp: new Date().toISOString(),
    });
  });

  app.get("/metrics", async (_req, res) => {
    subsGauge.reset();
    const subs = repo.listSubscriptions();
    const counts = new Map<string, number>();
    for (const sub of subs) {
      const key = `${sub.network}:${sub.sinkType}`;
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    for (const [key, count] of counts) {
      const [network = "unknown", sinkType = "unknown"] = key.split(":");
      subsGauge.set({ network, sink_type: sinkType }, count);
    }
    dlqGauge.set(repo.listDeadLetterDeliveries(500).length);
    sseSubscribersGauge.set(activeHub.getSubscriberCount());
    res.set("Content-Type", registry.contentType);
    res.send(await registry.metrics());
  });

  app.get("/api/v1/rpc/status", (_req, res) => {
    res.json({ success: true, data: rpcPool.getStatus() });
  });

  app.get("/api/v1/cursors", (_req, res) => {
    res.json({ success: true, data: repo.listCursors() });
  });

  // Subscriptions
  app.get("/api/v1/subscriptions", (req, res) => {
    const netParsed = req.query.network ? networkSchema.safeParse(req.query.network) : null;
    if (netParsed && !netParsed.success) {
      res.status(400).json({ success: false, error: "Invalid network filter" });
      return;
    }
    const subs = repo.listSubscriptions(netParsed?.data).map((s) => ({
      ...s,
      sinkConfig: redactSinkConfig(s.sinkConfig),
    }));
    res.json({ success: true, data: subs });
  });

  app.post("/api/v1/subscriptions", requireApiKey, (req, res, next) => {
    const parsed = createSubSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        success: false,
        error: "Invalid subscription payload",
        details: parsed.error.issues,
      });
      return;
    }
    try {
      const created = repo.createSubscription({
        ...parsed.data,
        sinkConfig: encryptSinkConfig(parsed.data.sinkConfig, config.CONFIG_ENCRYPTION_KEY),
      });
      res.status(201).json({
        success: true,
        data: { ...created, sinkConfig: redactSinkConfig(created.sinkConfig) },
      });
    } catch (err) {
      next(err);
    }
  });

  app.patch("/api/v1/subscriptions/:id", requireApiKey, (req, res, next) => {
    const parsed = updateSubSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        success: false,
        error: "Invalid subscription update payload",
        details: parsed.error.issues,
      });
      return;
    }
    try {
      const updatePayload = parsed.data.sinkConfig
        ? {
            ...parsed.data,
            sinkConfig: encryptSinkConfig(parsed.data.sinkConfig, config.CONFIG_ENCRYPTION_KEY),
          }
        : parsed.data;
      const updated = repo.updateSubscription(String(req.params.id), updatePayload);
      if (!updated) {
        res.status(404).json({ success: false, error: "Subscription not found" });
        return;
      }
      res.json({
        success: true,
        data: { ...updated, sinkConfig: redactSinkConfig(updated.sinkConfig) },
      });
    } catch (err) {
      next(err);
    }
  });

  app.delete("/api/v1/subscriptions/:id", requireApiKey, (req, res) => {
    const deleted = repo.deleteSubscription(String(req.params.id));
    if (!deleted) {
      res.status(404).json({ success: false, error: "Subscription not found" });
      return;
    }
    res.status(204).send();
  });

  app.post("/api/v1/subscriptions/:id/test", requireApiKey, async (req, res, next) => {
    const sub = repo.getSubscription(String(req.params.id));
    if (!sub) {
      res.status(404).json({ success: false, error: "Subscription not found" });
      return;
    }
    try {
      const syntheticId = `test-${crypto.randomUUID()}`;
      repo.enqueueDelivery({
        subscriptionId: sub.id,
        eventId: syntheticId,
        maxRetries: 1,
        payload: {
          id: syntheticId,
          network: sub.network,
          ledger: 0,
          ledgerClosedAt: new Date().toISOString(),
          type: "contract",
          contractId: sub.filter.contractIds?.[0] ?? null,
          txHash: "synthetic-test-event",
          topics: ["test", sub.name],
          topicsXdr: [],
          data: { message: "Synthetic test event from stellar-event-engine" },
          dataXdr: "",
          inSuccessfulContractCall: true,
        },
      });
      const summary = await activeDispatcher.flushDue(10);
      res.json({ success: true, data: { eventId: syntheticId, ...summary } });
    } catch (err) {
      next(err);
    }
  });

  // Events & polling
  app.post("/api/v1/polls/run", requireApiKey, async (_req, res, next) => {
    try {
      const summary = await activePoller.runOnce();
      res.json({ success: true, data: summary });
    } catch (err) {
      next(err);
    }
  });

  app.get("/api/v1/events", (req, res) => {
    const netParsed = req.query.network ? networkSchema.safeParse(req.query.network) : null;
    if (netParsed && !netParsed.success) {
      res.status(400).json({ success: false, error: "Invalid network filter" });
      return;
    }
    const events = repo.listEvents({
      network: netParsed?.data,
      contractId: typeof req.query.contractId === "string" ? req.query.contractId : undefined,
      startLedger: req.query.startLedger ? Number(req.query.startLedger) : undefined,
      endLedger: req.query.endLedger ? Number(req.query.endLedger) : undefined,
      limit: req.query.limit ? Number(req.query.limit) : 50,
    });
    res.json({ success: true, data: events });
  });

  // Replay stored events into a subscription's delivery outbox
  app.post("/api/v1/replays", requireApiKey, (req, res) => {
    const parsed = replaySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        success: false,
        error: "Invalid replay payload",
        details: parsed.error.issues,
      });
      return;
    }
    const sub = repo.getSubscription(parsed.data.subscriptionId);
    if (!sub) {
      res.status(404).json({ success: false, error: "Subscription not found" });
      return;
    }
    const stored = repo.listEvents({
      network: parsed.data.network,
      startLedger: parsed.data.startLedger,
      endLedger: parsed.data.endLedger,
      limit: parsed.data.limit ?? 200,
    });
    let replayed = 0;
    for (const event of stored) {
      if (!matchesEventFilter(event, sub.filter)) continue;
      const entry = repo.enqueueDelivery({
        subscriptionId: sub.id,
        eventId: `${event.id}:replay:${Date.now()}`,
        payload: event,
        maxRetries: config.MAX_DELIVERY_RETRIES,
      });
      if (entry) replayed += 1;
    }
    res.json({ success: true, data: { scanned: stored.length, enqueued: replayed } });
  });

  // Deliveries & DLQ
  app.get("/api/v1/deliveries/dlq", (_req, res) => {
    res.json({ success: true, data: repo.listDeadLetterDeliveries(50) });
  });

  app.post("/api/v1/deliveries/dlq/:id/retry", requireApiKey, async (req, res) => {
    const retried = repo.retryDeadLetterDelivery(String(req.params.id));
    if (!retried) {
      res.status(404).json({ success: false, error: "Dead-letter delivery not found" });
      return;
    }
    if (req.query.flush === "true") {
      await activeDispatcher.flushDue(10);
    }
    res.json({ success: true, data: retried });
  });

  // Live Server-Sent Events (SSE) stream
  app.get("/api/v1/stream/events", (req, res) => {
    const netParsed = req.query.network ? networkSchema.safeParse(req.query.network) : null;
    if (netParsed && !netParsed.success) {
      res.status(400).json({ success: false, error: "Invalid network filter" });
      return;
    }
    const contractId = typeof req.query.contractId === "string" ? req.query.contractId : undefined;
    const topicPattern =
      typeof req.query.topic === "string"
        ? req.query.topic
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean)
        : undefined;

    res.setHeader("Content-Type", "text/event-stream");
    res.setHeader("Cache-Control", "no-cache");
    res.setHeader("Connection", "keep-alive");
    res.flushHeaders?.();
    res.write(": connected\n\n");

    const unsubscribe = activeHub.subscribe(
      (event) => {
        res.write(`id: ${event.id}\nevent: soroban_event\ndata: ${JSON.stringify(event)}\n\n`);
      },
      {
        network: netParsed?.data,
        filter: {
          contractIds: contractId ? [contractId] : undefined,
          topicPattern,
        },
      },
    );

    const keepAlive = setInterval(() => {
      res.write(": ping\n\n");
    }, 25_000);
    keepAlive.unref?.();

    req.on("close", () => {
      clearInterval(keepAlive);
      unsubscribe();
    });
  });

  // Error handler
  app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    const message = err instanceof Error ? err.message : "Internal server error";
    if (message.includes("UNIQUE constraint failed")) {
      res.status(409).json({ success: false, error: "Resource already exists" });
      return;
    }
    logger.error({ err }, "Unhandled API error");
    res.status(500).json({ success: false, error: "Internal server error" });
  });

  return app;
}
