/**
 * Bounded-concurrency push queue.
 *
 * The old replay launched every round's full subscriber list at once, so
 * three rounds in flight could hit the same subscriber's ledger row
 * simultaneously. This queue:
 *
 * - caps in-flight pushes across distinct ledger keys (`concurrency`,
 *   default 3 — the observed steady-state parallelism),
 * - runs every task sharing a ledger key on one serialized promise chain,
 *   so a subscriber can never have two writers on the same local-day row,
 * - sends at most once per key while the key is active; later enqueues for
 *   an active key only bump the durable attempt count (replay dedupe),
 * - applies backpressure: enqueue resolves only when that task settles.
 *
 * Idempotency at the storage layer remains the real guarantee; the chain and
 * active-key dedupe are defense-in-depth that also cut duplicate work.
 */

import type { PushStorage } from "./storage.ts";

export interface PushTask {
  ledgerRowKey: string;
  subscriberId: string;
  timezone: string;
  localDateKey: string;
  plannedAt: number;
}

export interface PushResult {
  task: PushTask;
  /** True when this call actually performed the send; false on dedupe. */
  sent: boolean;
  ok: boolean;
}

export type Sender = (task: PushTask) => Promise<void>;

export interface PushQueueOptions {
  concurrency?: number;
}

interface KeyState {
  /** Tail of the serialized chain; each enqueue appends onto this. */
  chain: Promise<void>;
  /** Tasks still referencing this key (queued on the chain or running). */
  refs: number;
  /** Whether this active window has already performed a send. */
  sent: boolean;
}

export class PushQueue {
  private readonly concurrency: number;
  private activeSlots = 0;
  private readonly waitersForSlot: (() => void)[] = [];
  private readonly keys = new Map<string, KeyState>();
  private drainWaiters: (() => void)[] = [];

  constructor(
    private readonly storage: PushStorage,
    private readonly sender: Sender,
    options: PushQueueOptions = {},
  ) {
    this.concurrency = options.concurrency ?? 3;
  }

  /**
   * Enqueue a push. Resolves once this specific task has settled. Rejects
   * only on infrastructure errors; sender failures are captured in the
   * returned result and recorded on the ledger row.
   */
  enqueue(task: PushTask): Promise<PushResult> {
    let state = this.keys.get(task.ledgerRowKey);
    if (!state) {
      state = { chain: Promise.resolve(), refs: 0, sent: false };
      this.keys.set(task.ledgerRowKey, state);
    }
    state.refs += 1;

    return new Promise<PushResult>((resolve, reject) => {
      const appended = state!.chain
        .then(() => this.withSlot(() => this.runTask(task, state!)))
        .then(resolve, reject)
        .finally(() => {
          state!.refs -= 1;
          if (state!.refs === 0) this.keys.delete(task.ledgerRowKey);
          this.tickDrain();
        });
      // Keep the chain itself rejection-free, and remember the new tail so
      // the next enqueue waits for this task rather than racing it.
      state!.chain = appended.catch(() => undefined);
    });
  }

  /** Number of pushes currently executing (holding a concurrency slot). */
  get activeCount(): number {
    return this.activeSlots;
  }

  /** Number of tasks blocked waiting for a concurrency slot. */
  get pendingCount(): number {
    return this.waitersForSlot.length;
  }

  /** Resolve when every enqueued task has finished. */
  async drained(): Promise<void> {
    if (this.keys.size === 0) return;
    await new Promise<void>((resolve) => this.drainWaiters.push(resolve));
  }

  /** Run `fn` while holding one of the global concurrency slots. */
  private async withSlot<T>(fn: () => Promise<T>): Promise<T> {
    await this.acquireSlot();
    try {
      return await fn();
    } finally {
      this.releaseSlot();
    }
  }

  private acquireSlot(): Promise<void> {
    if (this.activeSlots < this.concurrency) {
      this.activeSlots += 1;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      // On hand-off the slot count was already paid by the releasing task,
      // so the waiter must not increment it again.
      this.waitersForSlot.push(resolve);
    });
  }

  private releaseSlot(): void {
    const next = this.waitersForSlot.shift();
    if (next) {
      // Hand the slot straight over; activeSlots stays the same, and the
      // waiter now owns that count.
      next();
    } else {
      this.activeSlots -= 1;
    }
  }

  private tickDrain(): void {
    if (this.keys.size !== 0) return;
    const waiters = this.drainWaiters;
    this.drainWaiters = [];
    for (const waiter of waiters) waiter();
  }

  private async runTask(task: PushTask, state: KeyState): Promise<PushResult> {
    // Durable, idempotent claim of the ledger row.
    await this.storage.upsertDelivery(
      task.subscriberId,
      task.localDateKey,
      task.timezone,
      task.plannedAt,
    );

    if (state.sent) {
      // An earlier task in this active window already sent; count only.
      return { task, sent: false, ok: true };
    }

    const row = this.storage.getRecord(task.ledgerRowKey);
    if (row && row.status === "delivered") {
      // A previous process lifetime already delivered this row; no resend.
      return { task, sent: false, ok: true };
    }

    await this.storage.markStatus(task.ledgerRowKey, "sending", task.plannedAt);
    try {
      await this.sender(task);
      state.sent = true;
      await this.storage.markStatus(task.ledgerRowKey, "delivered", task.plannedAt);
      return { task, sent: true, ok: true };
    } catch {
      await this.storage.markStatus(task.ledgerRowKey, "failed", task.plannedAt);
      return { task, sent: true, ok: false };
    }
  }
}
