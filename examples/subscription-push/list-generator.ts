/**
 * Streaming push-list generation with a hard memory ceiling.
 *
 * The old builder materialized every subscriber's full report (2.5 minutes
 * of CPU work each, in the observed rollout) into one array before sending,
 * so a large rollout had no bound on resident memory. This implementation:
 *
 * - pulls subscribers from an async iterable, one batch at a time,
 * - renders and emits each entry immediately,
 * - tracks retained bytes against a budget (default 180 MB) and aborts the
 *   generation before crossing it, instead of OOM-killing the process,
 * - never holds more than one batch plus the currently buffered chunk.
 */

export const DEFAULT_MEMORY_CAP_BYTES = 180 * 1024 * 1024;

export interface ListEntry {
  subscriberId: string;
  timezone: string;
  localDateKey: string;
  payload: string;
  byteSize: number;
}

export interface ListChunk {
  entries: ListEntry[];
}

export interface MemoryMeter {
  /** Currently retained bytes attributed to the generator. */
  usedBytes(): number;
}

/** Default meter reads real V8 heap usage; tests inject a deterministic one. */
export class HeapMeter implements MemoryMeter {
  usedBytes(): number {
    const usage = (globalThis as { process?: { memoryUsage?: () => { heapUsed: number } } })
      .process?.memoryUsage;
    return typeof usage === "function" ? usage().heapUsed : 0;
  }
}

export interface GenerateOptions {
  batchSize?: number;
  memoryCapBytes?: number;
  meter?: MemoryMeter;
}

export class MemoryCapExceededError extends Error {
  constructor(public readonly usedBytes: number, public readonly capBytes: number) {
    super(`Push list generation exceeded memory cap: ${usedBytes} > ${capBytes} bytes`);
    this.name = "MemoryCapExceededError";
  }
}

export type EntryRenderer = (subscriber: {
  id: string;
  timezone: string;
}) => Promise<ListEntry> | ListEntry;

/**
 * Generate push entries in bounded memory.
 *
 * Each yielded chunk contains at most `batchSize` entries and is intended to
 * be consumed (e.g. enqueued and released) before the next chunk is pulled,
 * keeping peak retained memory at roughly one batch plus sender in-flight
 * state — well under the cap.
 */
export async function* generatePushList(
  subscribers: AsyncIterable<{ id: string; timezone: string }> | Iterable<{
    id: string;
    timezone: string;
  }>,
  render: EntryRenderer,
  options: GenerateOptions = {},
): AsyncGenerator<ListChunk> {
  const batchSize = options.batchSize ?? 500;
  const capBytes = options.memoryCapBytes ?? DEFAULT_MEMORY_CAP_BYTES;
  const meter = options.meter ?? new HeapMeter();

  let batch: ListEntry[] = [];
  let retainedBytes = 0;

  const checkCap = (): void => {
    const used = Math.max(meter.usedBytes(), retainedBytes);
    if (used > capBytes) {
      throw new MemoryCapExceededError(used, capBytes);
    }
  };

  for await (const subscriber of subscribers) {
    checkCap();
    const entry = await render(subscriber);
    retainedBytes += entry.byteSize;
    batch.push(entry);

    if (batch.length >= batchSize) {
      checkCap();
      yield { entries: batch };
      // The consumer is expected to have enqueued the chunk; release it.
      retainedBytes = 0;
      batch = [];
    }
  }

  if (batch.length > 0) {
    checkCap();
    yield { entries: batch };
  }
}
