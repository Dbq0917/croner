/**
 * Durable state storage for the subscription-push scheduler.
 *
 * Two independent facts are persisted:
 *
 * 1. The run watermark (`lastPlannedRun`) — the most recent scheduled
 *    occurrence that has been enqueued. After a crash this is the anchor used
 *    to re-enqueue every missed round, so "machine down for six rounds" comes
 *    back as six rounds instead of zero.
 * 2. The delivery ledger — one row per (subscriber, local calendar day).
 *    The row key is the idempotency key. Concurrent rounds writing the same
 *    key collapse onto the same row instead of racing on a shared `count`.
 *
 * The storage is a tiny JSON document behind an in-process mutex. Every
 * mutating method flushes to disk before returning, so a process that dies
 * halfway through a round never loses the watermark of work already accepted.
 */

export type PushStatus = "pending" | "sending" | "delivered" | "failed";

export interface DeliveryRecord {
  /** Idempotency key: `${subscriberId}:${localDateKey}`. */
  key: string;
  subscriberId: string;
  /** Local calendar day in the subscriber's timezone, e.g. `2026-12-11`. */
  localDateKey: string;
  /** Subscriber timezone, kept so the bucket can be audited later. */
  timezone: string;
  /** The planned round instant (epoch ms) that first created this row. */
  plannedAt: number;
  /** Last round instant (epoch ms) that touched the row, for replay tracing. */
  updatedAt: number;
  status: PushStatus;
  /** How many enqueue attempts targeted this key. The row itself stays one. */
  attempts: number;
}

export interface PushState {
  /** Epoch ms of the latest scheduled round that was durably enqueued. */
  lastPlannedRun: number | null;
  /** Ledger keyed by `${subscriberId}:${localDateKey}`. */
  ledger: Record<string, DeliveryRecord>;
}

export interface StateSink {
  load(): string | null;
  save(serialized: string): void;
}

/** In-memory sink used by tests; production code supplies a file-based one. */
export class MemorySink implements StateSink {
  private blob: string | null = null;
  load(): string | null {
    return this.blob;
  }
  save(serialized: string): void {
    this.blob = serialized;
  }
}

export class JsonFileSink implements StateSink {
  /** Minimal structural type so no Node type package is required here. */
  constructor(
    private readonly path: string,
    private readonly fs: {
      existsSync: (path: string) => boolean;
      readFileSync: (path: string, encoding: "utf8") => string;
      writeFileSync: (path: string, data: string) => void;
      renameSync: (from: string, to: string) => void;
    },
  ) {}
  load(): string | null {
    if (!this.fs.existsSync(this.path)) return null;
    return this.fs.readFileSync(this.path, "utf8");
  }
  save(serialized: string): void {
    const tmp = `${this.path}.tmp`;
    this.fs.writeFileSync(tmp, serialized);
    this.fs.renameSync(tmp, this.path);
  }
}

function emptyState(): PushState {
  return { lastPlannedRun: null, ledger: {} };
}

export class PushStorage {
  private state: PushState;
  /** Serializes all read-modify-write transactions in this process. */
  private txChain: Promise<unknown> = Promise.resolve();

  constructor(private readonly sink: StateSink) {
    const raw = sink.load();
    this.state = raw ? (JSON.parse(raw) as PushState) : emptyState();
    if (!this.state.ledger) this.state.ledger = {};
  }

  getWatermark(): number | null {
    return this.state.lastPlannedRun;
  }

  /**
   * Advance the watermark. Only moves forward; a stale replay can never roll
   * the anchor backwards and resurrect already-enqueued rounds.
   */
  async advanceWatermark(plannedAt: number): Promise<void> {
    await this.transaction(() => {
      if (this.state.lastPlannedRun === null || plannedAt > this.state.lastPlannedRun) {
        this.state.lastPlannedRun = plannedAt;
      }
    });
  }

  /**
   * Idempotent ledger upsert.
   *
   * Returns the row and whether it was created by this call. Two concurrent
   * rounds for the same subscriber/day both go through the serialized
   * transaction: the first creates one row, the second only bumps `attempts`.
   * There is no read-modify-write on a shared counter, so concurrent writers
   * can never clobber each other (the old "count landed on 2 instead of 7"
   * failure mode is structurally impossible).
   */
  async upsertDelivery(
    subscriberId: string,
    localDateKey: string,
    timezone: string,
    plannedAt: number,
  ): Promise<{ record: DeliveryRecord; created: boolean }> {
    return this.transaction(() => {
      const key = `${subscriberId}:${localDateKey}`;
      const existing = this.state.ledger[key];
      if (existing) {
        existing.attempts += 1;
        existing.updatedAt = plannedAt;
        return { record: existing, created: false };
      }
      const record: DeliveryRecord = {
        key,
        subscriberId,
        localDateKey,
        timezone,
        plannedAt,
        updatedAt: plannedAt,
        status: "pending",
        attempts: 1,
      };
      this.state.ledger[key] = record;
      return { record, created: true };
    });
  }

  async markStatus(key: string, status: PushStatus, at: number): Promise<void> {
    await this.transaction(() => {
      const record = this.state.ledger[key];
      if (record) {
        record.status = status;
        record.updatedAt = at;
      }
    });
  }

  getRecord(key: string): DeliveryRecord | undefined {
    return this.state.ledger[key];
  }

  listRecords(): DeliveryRecord[] {
    return Object.values(this.state.ledger);
  }

  /**
   * Run `fn` as an atomic read-modify-write. The mutex makes the critical
   * section exclusive within the process; the flush makes its result durable
   * before any caller can observe completion.
   */
  private transaction<T>(fn: () => T): Promise<T> {
    const run = this.txChain.then(() => {
      const result = fn();
      this.sink.save(JSON.stringify(this.state));
      return result;
    });
    // Keep the chain alive even if one transaction rejects.
    this.txChain = run.catch(() => undefined);
    return run;
  }
}
