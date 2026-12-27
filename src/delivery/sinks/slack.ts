import { postJsonSafe } from "../../security/pinnedPost";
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

    const res = await postJsonSafe(
      this.config.webhookUrl,
      JSON.stringify({ text, content: text }),
      { "Content-Type": "application/json" },
      { allowPrivate: this.config.allowPrivate, timeoutMs: this.config.timeoutMs },
    );

    if (!res.ok) {
      throw new Error(`Slack/Discord webhook failed with HTTP ${res.status}`);
    }
  }
}
