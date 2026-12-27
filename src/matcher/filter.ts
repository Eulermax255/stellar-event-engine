import type { EventFilter, NormalizedEvent } from "../db/types";

function topicSegmentToString(value: unknown): string {
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return JSON.stringify(value);
}

/**
 * Match a decoded topic array against a wildcard pattern.
 * - `*` matches exactly one segment
 * - `**` matches zero or more trailing segments
 */
export function matchTopicPattern(topics: unknown[], pattern: string[]): boolean {
  if (pattern.length === 0) return true;
  const segments = topics.map(topicSegmentToString);

  let i = 0;
  while (i < pattern.length) {
    const expected = pattern[i];
    if (expected === "**") {
      return true;
    }
    if (i >= segments.length) {
      return false;
    }
    if (expected !== "*" && expected !== segments[i]) {
      return false;
    }
    i += 1;
  }

  return segments.length === pattern.length;
}

export function matchesEventFilter(event: NormalizedEvent, filter: EventFilter): boolean {
  if (filter.eventType && filter.eventType !== "all" && event.type !== filter.eventType) {
    return false;
  }

  if (filter.contractIds && filter.contractIds.length > 0) {
    if (!event.contractId || !filter.contractIds.includes(event.contractId)) {
      return false;
    }
  }

  if (filter.topicPattern && filter.topicPattern.length > 0) {
    if (!matchTopicPattern(event.topics, filter.topicPattern)) {
      return false;
    }
  }

  return true;
}
