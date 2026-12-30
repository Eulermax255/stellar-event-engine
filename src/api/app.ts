import crypto from "node:crypto";
import cors from "cors";
import express, { type NextFunction, type Request, type Response } from "express";
import helmet from "helmet";
import pinoHttp from "pino-http";
import client from "prom-client";
import { z } from "zod";
import type { EnvConfig } from "../config/env";
import { EventEnricher } from "../decoder/enricher";
import type { EventEngineRepository } from "../db/types";
import { DeliveryDispatcher } from "../delivery/dispatcher";
import { matchesEventFilter } from "../matcher/filter";
import type { RpcPool } from "../rpc/pool";
import { encryptSinkConfig } from "../security/crypto";
import { EventStreamHub } from "../stream/hub";
import { logger } from "../utils/logger";
import { EventBackfiller } from "../worker/backfill";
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

const httpUrlSchema = z
  .string()
  .url()
  .refine((u) => u.startsWith("http://") || u.startsWith("https://"), {
    message: "URL must use http:// or https://",
  });

const webhookSinkConfigSchema = z
  .object({
    url: httpUrlSchema,
    secret: z.string().min(1).optional(),
  })
  .passthrough();

const slackSinkConfigSchema = z
  .object({
    webhookUrl: httpUrlSchema,
  })
  .passthrough();

const redisSinkConfigSchema = z
  .object({
    channel: z.string().trim().min(1),
    mode: z.enum(["pubsub", "stream"]).optional(),
  })
  .passthrough();

function validateSinkConfig(
  sinkType: z.infer<typeof sinkTypeSchema>,
  sinkConfig: Record<string, unknown>,
) {
  switch (sinkType) {
    case "webhook":
      return webhookSinkConfigSchema.safeParse(sinkConfig);
    case "slack":
      return slackSinkConfigSchema.safeParse(sinkConfig);
    case "redis":
      return redisSinkConfigSchema.safeParse(sinkConfig);
  }
}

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
    source: z.enum(["local", "rpc", "archive"]).default("local"),
  })
  .strict();

const backfillSchema = z
  .object({
    network: networkSchema,
    startLedger: z.number().int().positive(),
    endLedger: z.number().int().positive(),
    subscriptionId: z.string().uuid().optional(),
    contractIds: z.array(z.string().min(1)).max(5).optional(),
    source: z.enum(["rpc", "archive"]).default("rpc"),
    limit: z.number().int().min(1).max(2000).optional(),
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
  enricher?: EventEnricher;
  backfiller?: EventBackfiller;
}

export function createApp({
  config,
  repo,
  rpcPool,
  hub,
  poller,
  dispatcher,
  enricher,
  backfiller,
}: AppDependencies): express.Express {
  const activeHub = hub ?? new EventStreamHub();
  const activeEnricher =
    enricher ??
    new EventEnricher(rpcPool, {
      enableContractSpec: config.ENABLE_CONTRACT_SPEC_DECODING,
    });
  const activeDispatcher =
    dispatcher ??
    new DeliveryDispatcher(repo, {
      allowPrivateWebhooks: config.ALLOW_PRIVATE_WEBHOOKS,
      webhookTimeoutMs: config.WEBHOOK_TIMEOUT_MS,
      baseBackoffMs: config.RETRY_BASE_BACKOFF_MS,
      encryptionKey: config.CONFIG_ENCRYPTION_KEY,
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

  const cursorResetsCounter = new client.Counter({
    name: "event_engine_cursor_resets_total",
    help: "Total number of expired Soroban RPC cursor resets",
    labelNames: ["network"] as const,
    registers: [registry],
  });

  const activePoller =
    poller ??
    new EventPoller(repo, rpcPool, activeHub, {
      intervalMs: config.POLL_INTERVAL_MS,
      maxEventsPerPoll: config.MAX_EVENTS_PER_POLL,
      maxPagesPerPoll: config.MAX_PAGES_PER_POLL,
      historyLimit: config.EVENT_HISTORY_LIMIT,
      maxDeliveryRetries: config.MAX_DELIVERY_RETRIES,
      enricher: activeEnricher,
      onCursorReset: (network) => cursorResetsCounter.inc({ network }),
    });

  const activeBackfiller =
    backfiller ??
    new EventBackfiller(repo, rpcPool, {
      enricher: activeEnricher,
      archiveBaseUrl: config.ARCHIVE_BASE_URL,
      allowPrivateUrls: config.ALLOW_PRIVATE_WEBHOOKS,
      maxDeliveryRetries: config.MAX_DELIVERY_RETRIES,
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
    const queryKey = typeof req.query.apiKey === "string" ? req.query.apiKey : "";
    const provided = headerKey || queryKey;
    if (!provided || !safeEqual(provided, config.API_KEY)) {
      res.status(401).json({ success: false, error: "Unauthorized" });
      return;
    }
    next();
  };

  // Health & observability (kept open for Kubernetes/Prometheus probes)
  app.get("/api/v1/health/live", (_req, res) => {
    res.json({ status: "ok", timestamp: new Date().toISOString() });
  });

  app.get("/api/v1/health/ready", async (_req, res, next) => {
    try {
      const dbOk = await repo.ping();
      res.status(dbOk ? 200 : 503).json({
        status: dbOk ? "ready" : "degraded",
        checks: { database: dbOk ? "ok" : "error" },
        timestamp: new Date().toISOString(),
      });
    } catch (err) {
      next(err);
    }
  });

  app.get("/metrics", async (_req, res, next) => {
    try {
      subsGauge.reset();
      const subs = await repo.listSubscriptions();
      const counts = new Map<string, number>();
      for (const sub of subs) {
        const key = `${sub.network}:${sub.sinkType}`;
        counts.set(key, (counts.get(key) ?? 0) + 1);
      }
      for (const [key, count] of counts) {
        const [network = "unknown", sinkType = "unknown"] = key.split(":");
        subsGauge.set({ network, sink_type: sinkType }, count);
      }
      const dlq = await repo.listDeadLetterDeliveries(500);
      dlqGauge.set(dlq.length);
      sseSubscribersGauge.set(activeHub.getSubscriberCount());
      res.set("Content-Type", registry.contentType);
      res.send(await registry.metrics());
    } catch (err) {
      next(err);
    }
  });

  app.get("/api/v1/rpc/status", requireApiKey, (_req, res) => {
    res.json({ success: true, data: rpcPool.getStatus() });
  });

  app.get("/api/v1/cursors", requireApiKey, async (_req, res, next) => {
    try {
      res.json({ success: true, data: await repo.listCursors() });
    } catch (err) {
      next(err);
    }
  });

  // Subscriptions
  app.get("/api/v1/subscriptions", requireApiKey, async (req, res, next) => {
    const netParsed = req.query.network ? networkSchema.safeParse(req.query.network) : null;
    if (netParsed && !netParsed.success) {
      res.status(400).json({ success: false, error: "Invalid network filter" });
      return;
    }
    try {
      const subs = (await repo.listSubscriptions(netParsed?.data)).map((s) => ({
        ...s,
        sinkConfig: redactSinkConfig(s.sinkConfig),
      }));
      res.json({ success: true, data: subs });
    } catch (err) {
      next(err);
    }
  });

  app.post("/api/v1/subscriptions", requireApiKey, async (req, res, next) => {
    const parsed = createSubSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        success: false,
        error: "Invalid subscription payload",
        details: parsed.error.issues,
      });
      return;
    }
    const sinkCheck = validateSinkConfig(parsed.data.sinkType, parsed.data.sinkConfig);
    if (!sinkCheck.success) {
      res.status(400).json({
        success: false,
        error: "Invalid sinkConfig for sinkType",
        details: sinkCheck.error.issues,
      });
      return;
    }
    try {
      const created = await repo.createSubscription({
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

  app.patch("/api/v1/subscriptions/:id", requireApiKey, async (req, res, next) => {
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
      const id = String(req.params.id);
      if (parsed.data.sinkType || parsed.data.sinkConfig) {
        const existing = await repo.getSubscription(id);
        if (!existing) {
          res.status(404).json({ success: false, error: "Subscription not found" });
          return;
        }
        const effectiveType = parsed.data.sinkType ?? existing.sinkType;
        const effectiveConfig = parsed.data.sinkConfig ?? existing.sinkConfig;
        const sinkCheck = validateSinkConfig(effectiveType, effectiveConfig);
        if (!sinkCheck.success) {
          res.status(400).json({
            success: false,
            error: "Invalid sinkConfig for sinkType",
            details: sinkCheck.error.issues,
          });
          return;
        }
      }
      const updatePayload = parsed.data.sinkConfig
        ? {
            ...parsed.data,
            sinkConfig: encryptSinkConfig(parsed.data.sinkConfig, config.CONFIG_ENCRYPTION_KEY),
          }
        : parsed.data;
      const updated = await repo.updateSubscription(id, updatePayload);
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

  app.delete("/api/v1/subscriptions/:id", requireApiKey, async (req, res, next) => {
    try {
      const deleted = await repo.deleteSubscription(String(req.params.id));
      if (!deleted) {
        res.status(404).json({ success: false, error: "Subscription not found" });
        return;
      }
      res.status(204).send();
    } catch (err) {
      next(err);
    }
  });

  app.post("/api/v1/subscriptions/:id/test", requireApiKey, async (req, res, next) => {
    try {
      const sub = await repo.getSubscription(String(req.params.id));
      if (!sub) {
        res.status(404).json({ success: false, error: "Subscription not found" });
        return;
      }
      const syntheticId = `test-${crypto.randomUUID()}`;
      await repo.enqueueDelivery({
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

  app.get("/api/v1/events", requireApiKey, async (req, res, next) => {
    const netParsed = req.query.network ? networkSchema.safeParse(req.query.network) : null;
    if (netParsed && !netParsed.success) {
      res.status(400).json({ success: false, error: "Invalid network filter" });
      return;
    }
    try {
      const events = await repo.listEvents({
        network: netParsed?.data,
        contractId: typeof req.query.contractId === "string" ? req.query.contractId : undefined,
        startLedger: req.query.startLedger ? Number(req.query.startLedger) : undefined,
        endLedger: req.query.endLedger ? Number(req.query.endLedger) : undefined,
        limit: req.query.limit ? Number(req.query.limit) : 50,
      });
      res.json({ success: true, data: events });
    } catch (err) {
      next(err);
    }
  });

  // Replay stored events or backfill from RPC/archive into a subscription's delivery outbox
  app.post("/api/v1/replays", requireApiKey, async (req, res, next) => {
    const parsed = replaySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        success: false,
        error: "Invalid replay payload",
        details: parsed.error.issues,
      });
      return;
    }
    try {
      const sub = await repo.getSubscription(parsed.data.subscriptionId);
      if (!sub) {
        res.status(404).json({ success: false, error: "Subscription not found" });
        return;
      }

      if (parsed.data.source !== "local") {
        const result = await activeBackfiller.backfill({
          network: parsed.data.network,
          startLedger: parsed.data.startLedger,
          endLedger: parsed.data.endLedger ?? parsed.data.startLedger,
          subscriptionId: sub.id,
          source: parsed.data.source,
          limit: parsed.data.limit,
        });
        res.json({ success: true, data: result });
        return;
      }

      const stored = await repo.listEvents({
        network: parsed.data.network,
        startLedger: parsed.data.startLedger,
        endLedger: parsed.data.endLedger,
        limit: parsed.data.limit ?? 200,
      });
      let replayed = 0;
      for (const event of stored) {
        if (!matchesEventFilter(event, sub.filter)) continue;
        const entry = await repo.enqueueDelivery({
          subscriptionId: sub.id,
          eventId: `${event.id}:replay:${Date.now()}`,
          payload: event,
          maxRetries: config.MAX_DELIVERY_RETRIES,
        });
        if (entry) replayed += 1;
      }
      res.json({ success: true, data: { scanned: stored.length, enqueued: replayed } });
    } catch (err) {
      next(err);
    }
  });

  // Backfill historical ledgers from Soroban RPC or Galexie/ledger archive
  app.post("/api/v1/backfills", requireApiKey, async (req, res, next) => {
    const parsed = backfillSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        success: false,
        error: "Invalid backfill payload",
        details: parsed.error.issues,
      });
      return;
    }
    try {
      const result = await activeBackfiller.backfill(parsed.data);
      res.json({ success: true, data: result });
    } catch (err) {
      const msg = err instanceof Error ? err.message : "";
      if (msg === "Subscription not found") {
        res.status(404).json({ success: false, error: msg });
        return;
      }
      if (
        msg.includes("endLedger") ||
        msg.includes("ARCHIVE_BASE_URL") ||
        msg.includes("cannot exceed")
      ) {
        res.status(400).json({ success: false, error: msg });
        return;
      }
      next(err);
    }
  });

  // Deliveries & DLQ
  app.get("/api/v1/deliveries/dlq", requireApiKey, async (_req, res, next) => {
    try {
      res.json({ success: true, data: await repo.listDeadLetterDeliveries(50) });
    } catch (err) {
      next(err);
    }
  });

  app.post("/api/v1/deliveries/dlq/:id/retry", requireApiKey, async (req, res, next) => {
    try {
      const retried = await repo.retryDeadLetterDelivery(String(req.params.id));
      if (!retried) {
        res.status(404).json({ success: false, error: "Dead-letter delivery not found" });
        return;
      }
      if (req.query.flush === "true") {
        await activeDispatcher.flushDue(10);
      }
      res.json({ success: true, data: retried });
    } catch (err) {
      next(err);
    }
  });

  // Live Server-Sent Events (SSE) stream
  app.get("/api/v1/stream/events", requireApiKey, (req, res) => {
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
    if (message.includes("UNIQUE constraint failed") || message.includes("duplicate key value")) {
      res.status(409).json({ success: false, error: "Resource already exists" });
      return;
    }
    logger.error({ err }, "Unhandled API error");
    res.status(500).json({ success: false, error: "Internal server error" });
  });

  return app;
}
