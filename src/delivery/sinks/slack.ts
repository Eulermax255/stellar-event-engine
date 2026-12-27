import { assertSafeWebhookUrl } from "../../security/ssrf";
import type { EventDeliveryContext, EventSink } from "../types";

export interface SlackSinkConfig {
  webhookUrl: string;
  allowPrivate?: boolean;
  timeoutMs?: number;
}

/**
 * Formats and delivers Soroban events to Slack or Discord incoming webhooks.
 */
export class SlackSink implements EventSink {
  readonly type = "slack" as const;

  constructor(private readonly config: SlackSinkConfig) {}

  async deliver(context: EventDeliveryContext): Promise<void> {
    await assertSafeWebhookUrl(this.config.webhookUrl, this.config.allowPrivate ?? false);

    const { event } = context;
    const topicsSummary = event.topics.map((t) => JSON.stringify(t)).join(" / ");
    const text = [
      `*Soroban Event (${event.network} • ledger ${event.ledger})*`,
      event.contractId ? `Contract: \`${event.contractId}\`` : null,
      topicsSummary ? `Topics: \`${topicsSummary}\`` : null,
      `Tx: \`${event.txHash}\``,
      `Data: \`\`\`${JSON.stringify(event.data)}\`\`\``,
    ]
      .filter(Boolean)
      .join("\n");

    const res = await fetch(this.config.webhookUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ text, content: text }),
      signal: AbortSignal.timeout(this.config.timeoutMs ?? 10_000),
    });

    if (!res.ok) {
      throw new Error(`Slack/Discord webhook failed with HTTP ${res.status}`);
    }
  }
}
