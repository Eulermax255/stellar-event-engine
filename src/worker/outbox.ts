import type { DeliveryDispatcher } from "../delivery/dispatcher";
import { logger } from "../utils/logger";

export class OutboxWorker {
  private timer: NodeJS.Timeout | null = null;
  private inFlight = false;

  constructor(
    private readonly dispatcher: DeliveryDispatcher,
    private readonly intervalMs = 5_000,
    private readonly batchSize = 50,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.tick();
    }, this.intervalMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async tick(): Promise<void> {
    if (this.inFlight) return;
    this.inFlight = true;
    try {
      const summary = await this.dispatcher.flushDue(this.batchSize);
      if (summary.attempted > 0) {
        logger.info(summary, "Flushed delivery outbox");
      }
    } catch (err) {
      logger.error({ err }, "Delivery outbox flush failed");
    } finally {
      this.inFlight = false;
    }
  }
}
