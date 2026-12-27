import http from "node:http";
import https from "node:https";
import net from "node:net";
import { resolveSafeWebhookUrl } from "./ssrf";

export interface PinnedPostResult {
  status: number;
  ok: boolean;
}

/**
 * Send an HTTP(S) POST pinned to the SSRF-validated IP address (closing DNS rebinding TOCTOU).
 * Falls back to `fetch` when `allowPrivate` is true so local dev/mock tests remain ergonomic.
 */
export async function postJsonSafe(
  rawUrl: string,
  body: string,
  headers: Record<string, string>,
  options: { allowPrivate?: boolean; timeoutMs?: number } = {},
): Promise<PinnedPostResult> {
  const { url, pinnedIp } = await resolveSafeWebhookUrl(rawUrl, options.allowPrivate ?? false);
  const timeoutMs = options.timeoutMs ?? 10_000;

  if (options.allowPrivate || !pinnedIp) {
    const res = await fetch(url.toString(), {
      method: "POST",
      headers,
      body,
      signal: AbortSignal.timeout(timeoutMs),
    });
    return { status: res.status, ok: res.ok };
  }

  const isHttps = url.protocol === "https:";
  const transport = isHttps ? https : http;
  const port = url.port ? Number(url.port) : isHttps ? 443 : 80;

  return new Promise<PinnedPostResult>((resolve, reject) => {
    const req = transport.request(
      {
        host: pinnedIp,
        port,
        path: `${url.pathname}${url.search}`,
        method: "POST",
        headers: {
          ...headers,
          Host: url.host,
          "Content-Length": String(Buffer.byteLength(body, "utf8")),
        },
        ...(net.isIP(url.hostname) === 0 ? { servername: url.hostname } : {}),
        timeout: timeoutMs,
      },
      (res) => {
        res.resume();
        const status = res.statusCode ?? 0;
        resolve({ status, ok: status >= 200 && status < 300 });
      },
    );
    req.once("error", reject);
    req.once("timeout", () => req.destroy(new Error("Webhook request timed out")));
    req.write(body);
    req.end();
  });
}
