import type { EventFilter, NormalizedEvent } from "../db/types";
import { matchesEventFilter } from "../matcher/filter";

export type EventListener = (event: NormalizedEvent) => void;

interface Subscriber {
  network?: NormalizedEvent["network"];
  filter: EventFilter;
  listener: EventListener;
}

/**
 * In-process pub/sub hub backing live SSE and WebSocket event streams.
 */
export class EventStreamHub {
  private readonly subscribers = new Set<Subscriber>();

  subscribe(
    listener: EventListener,
    options: { network?: NormalizedEvent["network"]; filter?: EventFilter } = {},
  ): () => void {
    const entry: Subscriber = {
      network: options.network,
      filter: options.filter ?? {},
      listener,
    };
    this.subscribers.add(entry);
    return () => {
      this.subscribers.delete(entry);
    };
  }

  publish(event: NormalizedEvent): void {
    for (const sub of this.subscribers) {
      if (sub.network && sub.network !== event.network) continue;
      if (!matchesEventFilter(event, sub.filter)) continue;
      sub.listener(event);
    }
  }

  getSubscriberCount(): number {
    return this.subscribers.size;
  }

  hasSubscribersForNetwork(network: NormalizedEvent["network"]): boolean {
    for (const sub of this.subscribers) {
      if (!sub.network || sub.network === network) return true;
    }
    return false;
  }

  hasUnfilteredSubscribersForNetwork(network: NormalizedEvent["network"]): boolean {
    for (const sub of this.subscribers) {
      if (sub.network && sub.network !== network) continue;
      const hasContracts = Boolean(sub.filter.contractIds && sub.filter.contractIds.length > 0);
      const hasTopics = Boolean(sub.filter.topicPattern && sub.filter.topicPattern.length > 0);
      if (!hasContracts && !hasTopics) {
        return true;
      }
    }
    return false;
  }
}
