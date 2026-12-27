import { signWebhookPayload } from "../../security/hmac";
import { assertSafeWebhookUrl } from "../../security/ssrf";
import type { EventDeliveryContext, EventSink } from "../types";

export interface WebhookSinkConfig {
  url: string;
  secret?: string;
  allowPrivate?: boolean;
  timeoutMs?: number;
}

export class WebhookSink implements EventSink {
  readonly type = "webhook" as const;

  constructor(private readonly config: WebhookSinkConfig) {}

  async deliver(context: EventDeliveryContext): Promise<void> {
    await assertSafeWebhookUrl(this.config.url, this.config.allowPrivate ?? false);

    const body = JSON.stringify({
      id: context.event.id,
      subscriptionId: context.subscriptionId,
      event: context.event,
    });
    const timestamp = Math.floor(Date.now() / 1000).toString();
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      "X-Event-Id": context.event.id,
      "X-Event-Idempotency-Key": context.idempotencyKey,
      "X-Event-Timestamp": timestamp,
    };
    if (this.config.secret) {
      headers["X-Event-Signature"] =
        `sha256=${signWebhookPayload(body, this.config.secret, timestamp)}`;
    }

    const res = await fetch(this.config.url, {
      method: "POST",
      headers,
      body,
      signal: AbortSignal.timeout(this.config.timeoutMs ?? 10_000),
    });

    if (!res.ok) {
      throw new Error(`Webhook delivery failed with HTTP ${res.status}`);
    }
  }
}
