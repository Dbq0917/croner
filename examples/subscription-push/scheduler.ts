/**
 * Subscription-push scheduler.
 *
 * Replaces the two broken patterns from the incident review:
 *
 * - "On restart, replay zero rounds": missed rounds are reconstructed from
 *   the durable watermark using Croner's pure schedule arithmetic
 *   (`previousRuns`), so every occurrence between the watermark and now is
 *   enqueued — six missed rounds come back as six rounds, missing zero.
 * - "nextRun always says 09:00 while the actual run drifts later and later":
 *   the timer is always armed against the *planned* occurrence returned by
 *   Croner, never against "now + processing duration". The displayed
 *   next-run time and the actual trigger therefore stay within timer
 *   jitter (well under two seconds), and processing a slow list cannot
 *   accumulate drift across days.
 *
 * Overlap is handled at the queue (per-key locks + bounded concurrency),
 * not with Croner's `protect`, which would skip whole rounds and recreate
 * the "six rounds, only two ran" failure.
 */

import { Cron } from "../../src/croner.ts";
import { generatePushList, type ListEntry } from "./list-generator.ts";
import { PushQueue, type PushTask } from "./queue.ts";
import { PushStorage } from "./storage.ts";
import { bucketByLocalDate, localDateKey, type Subscriber } from "./time-buckets.ts";

export interface SchedulerOptions {
  /** Cron pattern, default daily at 09:00 in each subscriber's zone. */
  pattern?: string;
  /** Timezone the pattern is evaluated in. */
  timezone: string;
  /** Push concurrency cap, default 3 (matches the observed steady state). */
  concurrency?: number;
  /** Entries rendered per batch during list generation. */
  batchSize?: number;
  /** Hard memory ceiling for list generation, default 180 MB. */
  memoryCapBytes?: number;
  /** Injectable clock, defaults to real time. */
  now?: () => number;
  /** Injectable timer, defaults to real setTimeout. */
  setTimer?: (callback: () => void, delayMs: number) => ReturnType<typeof setTimeout>;
  clearTimer?: (handle: ReturnType<typeof setTimeout>) => void;
}

export type SubscriberSource =
  | Iterable<Subscriber>
  | AsyncIterable<Subscriber>;

export class PushScheduler {
  private readonly cron: Cron;
  private readonly queue: PushQueue;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private readonly now: () => number;
  private readonly setTimer: (
    callback: () => void,
    delayMs: number,
  ) => ReturnType<typeof setTimeout>;
  private readonly clearTimer: (handle: ReturnType<typeof setTimeout>) => void;
  private stopped = false;

  constructor(
    private readonly storage: PushStorage,
    private readonly subscribers: () => SubscriberSource | Promise<SubscriberSource>,
    private readonly renderEntry: (subscriber: Subscriber, localDateKey: string) =>
      Promise<ListEntry> | ListEntry,
    sender: (task: PushTask) => Promise<void>,
    private readonly options: SchedulerOptions,
  ) {
    this.cron = new Cron(options.pattern ?? "0 9 * * *", {
      timezone: options.timezone,
      paused: true,
    });
    this.now = options.now ?? (() => Date.now());
    this.setTimer = options.setTimer ?? ((cb, delay) => setTimeout(cb, delay));
    this.clearTimer = options.clearTimer ?? ((handle) => clearTimeout(handle));
    this.queue = new PushQueue(storage, sender, {
      concurrency: options.concurrency ?? 3,
    });
  }

  /**
   * The next planned occurrence, as an absolute instant. This is the exact
   * value the timer is armed against, so the backend display and the real
   * trigger differ only by OS timer jitter.
   */
  getNextRun(): Date | null {
    return this.cron.nextRun(new Date(this.now()));
  }

  /**
   * Reconstruct and enqueue every planned round strictly after the stored
   * watermark and at or before `now`, oldest first. Returns the number of
   * rounds replayed.
   *
   * The watermark is advanced per round *before* its entries are enqueued,
   * and every ledger upsert is itself durable, so a crash mid-replay simply
   * resumes from the same anchor without duplicating rows.
   */
  async replayMissedRounds(): Promise<number> {
    const nowMs = this.now();
    const watermark = this.storage.getWatermark();

    // No anchor yet: nothing to replay; the first live round seeds it.
    if (watermark === null) return 0;

    // Ask Croner for a generous window of past occurrences, then keep those
    // strictly newer than the watermark and not in the future.
    const candidates = this.cron.previousRuns(500, new Date(nowMs))
      .map((date) => date.getTime())
      .filter((plannedAt) => plannedAt > watermark && plannedAt <= nowMs)
      .sort((a, b) => a - b);

    for (const plannedAt of candidates) {
      await this.storage.advanceWatermark(plannedAt);
      await this.dispatchRound(plannedAt);
    }
    return candidates.length;
  }

  /**
   * Start the scheduler: replay anything missed while down, then arm the
   * timer against the next planned occurrence.
   */
  async start(): Promise<void> {
    await this.replayMissedRounds();
    this.arm();
  }

  stop(): void {
    this.stopped = true;
    if (this.timer !== null) {
      this.clearTimer(this.timer);
      this.timer = null;
    }
  }

  /**
   * Dispatch one planned round. Subscribers are bucketed by their own local
   * calendar day at the round instant, then rendered and enqueued in
   * memory-bounded batches.
   */
  async dispatchRound(plannedAt: number): Promise<void> {
    const source = await this.subscribers();
    const stream = generatePushList(source, (subscriber) => {
      const dateKey = localDateKey(plannedAt, subscriber.timezone);
      return this.renderEntry(subscriber, dateKey);
    }, {
      batchSize: this.options.batchSize ?? 500,
      memoryCapBytes: this.options.memoryCapBytes,
    });

    for await (const chunk of stream) {
      for (const entry of chunk.entries) {
        const task: PushTask = {
          ledgerRowKey: `${entry.subscriberId}:${entry.localDateKey}`,
          subscriberId: entry.subscriberId,
          timezone: entry.timezone,
          localDateKey: entry.localDateKey,
          plannedAt,
        };
        // Backpressure: wait for queue capacity before feeding the next
        // entry so a replay burst cannot grow without bound.
        await this.queue.enqueue(task);
      }
    }
  }

  /**
   * Expose local-date buckets for a round; used by tests and by the
   * operations dashboard.
   */
  bucketRound(subscribers: Subscriber[], plannedAt: number): Map<string, Subscriber[]> {
    return bucketByLocalDate(subscribers, plannedAt);
  }

  async drained(): Promise<void> {
    await this.queue.drained();
  }

  get activePushes(): number {
    return this.queue.activeCount;
  }

  private arm(): void {
    if (this.stopped) return;
    const next = this.getNextRun();
    if (next === null) return;
    // Never leave two timers live: a re-arm always replaces the previous one.
    if (this.timer !== null) {
      this.clearTimer(this.timer);
      this.timer = null;
    }
    const plannedAt = next.getTime();
    const delay = Math.max(0, plannedAt - this.now());

    this.timer = this.setTimer(() => {
      void this.onPlannedRound(plannedAt);
    }, delay);
  }

  private async onPlannedRound(plannedAt: number): Promise<void> {
    // A timer must never fire its round early. In production a timer firing
    // late is normal; firing before the planned instant indicates a clock
    // jump, in which case re-arm against the same occurrence.
    if (this.now() < plannedAt) {
      this.arm();
      return;
    }
    await this.storage.advanceWatermark(plannedAt);
    try {
      await this.dispatchRound(plannedAt);
    } finally {
      if (!this.stopped) this.arm();
    }
  }
}
