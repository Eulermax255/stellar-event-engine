import type { NormalizedEvent, SinkType } from "../db/types";

export interface EventDeliveryContext {
  subscriptionId: string;
  idempotencyKey: string;
  event: NormalizedEvent;
}

export interface EventSink {
  readonly type: SinkType;
  deliver(context: EventDeliveryContext): Promise<void>;
}
