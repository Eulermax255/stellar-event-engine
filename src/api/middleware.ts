import crypto from "node:crypto";
import type { NextFunction, Request, Response } from "express";

export function requestIdMiddleware(req: Request, res: Response, next: NextFunction): void {
  const incoming = req.header("x-request-id");
  const requestId =
    incoming && incoming.length > 0 && incoming.length <= 128 ? incoming : crypto.randomUUID();
  res.setHeader("X-Request-Id", requestId);
  (req as Request & { requestId?: string }).requestId = requestId;
  next();
}

export interface RateLimiterOptions {
  windowMs: number;
  maxRequests: number;
  maxEntries?: number;
}

/**
 * Lightweight sliding-window in-memory rate limiter middleware with periodic
 * expired-bucket eviction and bounded map size.
 */
export function createRateLimiter(options: RateLimiterOptions) {
  const buckets = new Map<string, { count: number; resetAt: number }>();
  const maxEntries = Math.max(1, options.maxEntries ?? 10_000);

  const sweepExpired = (now: number) => {
    for (const [key, entry] of buckets) {
      if (entry.resetAt <= now) {
        buckets.delete(key);
      }
    }
  };

  const cleanupTimer = setInterval(
    () => sweepExpired(Date.now()),
    Math.max(options.windowMs, 30_000),
  );
  cleanupTimer.unref?.();

  return (req: Request, res: Response, next: NextFunction): void => {
    if (req.path === "/api/v1/health/live" || req.path === "/api/v1/health/ready") {
      next();
      return;
    }

    const key = req.ip ?? req.socket.remoteAddress ?? "unknown";
    const now = Date.now();
    let bucket = buckets.get(key);

    if (!bucket || bucket.resetAt <= now) {
      if (!bucket && buckets.size >= maxEntries) {
        sweepExpired(now);
        if (buckets.size >= maxEntries) {
          const oldestKey = buckets.keys().next().value;
          if (oldestKey !== undefined) {
            buckets.delete(oldestKey);
          }
        }
      }
      bucket = { count: 0, resetAt: now + options.windowMs };
      buckets.set(key, bucket);
    }

    bucket.count += 1;
    const remaining = Math.max(0, options.maxRequests - bucket.count);
    res.setHeader("X-RateLimit-Limit", String(options.maxRequests));
    res.setHeader("X-RateLimit-Remaining", String(remaining));
    res.setHeader("X-RateLimit-Reset", String(Math.ceil(bucket.resetAt / 1000)));

    if (bucket.count > options.maxRequests) {
      res.status(429).json({ success: false, error: "Too many requests" });
      return;
    }

    next();
  };
}
