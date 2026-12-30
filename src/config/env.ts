import dotenv from "dotenv";
import { z } from "zod";

dotenv.config();

const csvUrls = z
  .string()
  .default("")
  .transform((raw) =>
    raw
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean),
  );

const booleanString = (fallback: boolean) =>
  z
    .string()
    .optional()
    .transform((val) => {
      if (val === undefined || val === "") return fallback;
      return val.toLowerCase() === "true" || val === "1";
    });

const envSchema = z.object({
  PORT: z.coerce.number().int().min(1).max(65535).default(3020),
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  LOG_LEVEL: z.enum(["fatal", "error", "warn", "info", "debug", "trace", "silent"]).default("info"),
  API_KEY: z.string().optional().default(""),
  DB_DRIVER: z.enum(["sqlite", "postgres"]).default("sqlite"),
  SQLITE_PATH: z.string().default("./data/event-engine.db"),
  DATABASE_URL: z.string().optional().default(""),
  RPC_TESTNET_URLS: csvUrls,
  RPC_MAINNET_URLS: csvUrls,
  RPC_FUTURENET_URLS: csvUrls,
  POLL_INTERVAL_MS: z.coerce.number().int().min(1000).default(5000),
  MAX_EVENTS_PER_POLL: z.coerce.number().int().min(1).max(10000).default(100),
  MAX_PAGES_PER_POLL: z.coerce.number().int().min(1).max(100).default(10),
  EVENT_HISTORY_LIMIT: z.coerce.number().int().min(100).default(50000),
  ENABLE_CONTRACT_SPEC_DECODING: booleanString(true),
  ARCHIVE_BASE_URL: z.string().optional().default(""),
  ALLOW_PRIVATE_WEBHOOKS: booleanString(false),
  WEBHOOK_TIMEOUT_MS: z.coerce.number().int().min(500).max(60000).default(10000),
  MAX_DELIVERY_RETRIES: z.coerce.number().int().min(1).max(20).default(5),
  RETRY_BASE_BACKOFF_MS: z.coerce.number().int().min(100).default(5000),
  REDIS_URL: z.string().optional().default(""),
  CONFIG_ENCRYPTION_KEY: z.string().optional().default(""),
  RATE_LIMIT_WINDOW_MS: z.coerce.number().int().min(1000).default(60000),
  RATE_LIMIT_MAX_REQUESTS: z.coerce.number().int().min(1).default(120),
});

export type EnvConfig = z.infer<typeof envSchema>;

export function loadEnv(raw: NodeJS.ProcessEnv = process.env): EnvConfig {
  const parsed = envSchema.safeParse(raw);
  if (!parsed.success) {
    const details = parsed.error.issues
      .map((issue) => `${issue.path.join(".")}: ${issue.message}`)
      .join("; ");
    throw new Error(`Invalid environment configuration: ${details}`);
  }
  return parsed.data;
}

export const env = loadEnv();
