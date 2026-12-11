/**
 * Local-date bucketing.
 *
 * A push round fires at one absolute instant, but the ledger bucket is the
 * subscriber's *local* calendar day. Two subscribers in different zones can
 * therefore land on different dates from the same round, and a single
 * subscriber always lands on exactly one date — no off-by-one across
 * midnight, regardless of DST or half-hour offsets.
 *
 * Croner's `CronDate` already resolves an instant against an IANA timezone,
 * including historical DST rules, so we reuse it instead of hand-rolling
 * offset math.
 */

import { CronDate } from "../../src/date.ts";

export interface Subscriber {
  id: string;
  timezone: string;
}

function pad2(value: number): string {
  return value < 10 ? `0${value}` : String(value);
}

/** Format the local calendar day of `instantMs` in `timezone` as `YYYY-MM-DD`. */
export function localDateKey(instantMs: number, timezone: string): string {
  const local = new CronDate(new Date(instantMs), timezone);
  return `${local.year}-${pad2(local.month + 1)}-${pad2(local.day)}`;
}

/** Stable idempotency key for one subscriber's ledger row on one local day. */
export function ledgerKey(subscriberId: string, dateKey: string): string {
  return `${subscriberId}:${dateKey}`;
}

/**
 * Bucket subscribers by the local date a round at `instantMs` belongs to.
 * Returns a map keyed by local date, each value listing the subscribers whose
 * local calendar day that is.
 */
export function bucketByLocalDate(
  subscribers: Subscriber[],
  instantMs: number,
): Map<string, Subscriber[]> {
  const buckets = new Map<string, Subscriber[]>();
  for (const subscriber of subscribers) {
    const dateKey = localDateKey(instantMs, subscriber.timezone);
    const bucket = buckets.get(dateKey);
    if (bucket) {
      bucket.push(subscriber);
    } else {
      buckets.set(dateKey, [subscriber]);
    }
  }
  return buckets;
}
