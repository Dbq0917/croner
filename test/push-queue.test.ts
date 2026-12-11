import { assertEquals } from "@std/assert";
import { test } from "@cross/test";
import { MemorySink, PushStorage } from "../examples/subscription-push/storage.ts";
import { PushQueue, type PushTask } from "../examples/subscription-push/queue.ts";

function task(subscriberId: string, localDateKey: string, plannedAt: number): PushTask {
  return {
    ledgerRowKey: `${subscriberId}:${localDateKey}`,
    subscriberId,
    timezone: "Asia/Tokyo",
    localDateKey,
    plannedAt,
  };
}

test("push queue: never exceeds the concurrency cap", async () => {
  const storage = new PushStorage(new MemorySink());
  let active = 0;
  let peak = 0;
  const sender = (): Promise<void> => {
    active += 1;
    peak = Math.max(peak, active);
    return new Promise((resolve) => {
      setTimeout(() => {
        active -= 1;
        resolve();
      }, 10);
    });
  };
  const queue = new PushQueue(storage, sender, { concurrency: 3 });

  const tasks = Array.from({ length: 12 }, (_, index) =>
    task(`sub-${index}`, "2026-12-11", 1000));
  await Promise.all(tasks.map((item) => queue.enqueue(item)));

  assertEquals(peak, 3, "peak in-flight pushes stay at the configured cap");
  assertEquals(storage.listRecords().length, 12);
});

test("push queue: duplicate keys collapse onto one row and one send", async () => {
  const storage = new PushStorage(new MemorySink());
  let sends = 0;
  const sender = (): Promise<void> => {
    sends += 1;
    return new Promise((resolve) => {
      setTimeout(() => {
        resolve();
      }, 5);
    });
  };
  const queue = new PushQueue(storage, sender, { concurrency: 3 });

  // Six replay rounds: five share the same subscriber/day, plus one other
  // subscriber to prove the concurrency cap still works alongside dedupe.
  const rounds = [
    ...Array.from({ length: 5 }, (_, index) =>
      task("sub-1", "2026-12-11", 1000 * (index + 1))),
    task("sub-other", "2026-12-11", 1000),
  ];
  const results = await Promise.all(rounds.map((item) => queue.enqueue(item)));

  const subOneResults = results.slice(0, 5);
  assertEquals(subOneResults.filter((result) => result.sent).length, 1, "only one real send");
  assertEquals(subOneResults.filter((result) => !result.sent).length, 4, "four deduped");
  assertEquals(sends, 2, "one send per distinct ledger key");

  const shared = storage.getRecord("sub-1:2026-12-11")!;
  assertEquals(shared.attempts, 5, "all five rounds collapse onto one row");
  assertEquals(shared.status, "delivered");
  assertEquals(storage.listRecords().length, 2);
});

test("push queue: an already queued key is deduped without a second send", async () => {
  const storage = new PushStorage(new MemorySink());
  let sends = 0;
  const sender = (): Promise<void> => {
    sends += 1;
    return new Promise((resolve) => setTimeout(resolve, 10));
  };
  const queue = new PushQueue(storage, sender, { concurrency: 3 });

  // Two rounds target the same subscriber/day. Same-key tasks serialize, so
  // the second waits for the first, then dedupes instead of resending.
  const results = await Promise.all([
    queue.enqueue(task("sub-1", "2026-12-11", 1000)),
    queue.enqueue(task("sub-1", "2026-12-11", 2000)),
  ]);
  assertEquals(results[0].sent, true, "the first task performs the send");
  assertEquals(results[1].sent, false, "the duplicate task does not resend");
  assertEquals(sends, 1, "the push went out exactly once");
  assertEquals(storage.listRecords().length, 1);
  assertEquals(storage.getRecord("sub-1:2026-12-11")?.attempts, 2);
});

test("push queue: a failed send is recorded and does not crash the queue", async () => {
  const storage = new PushStorage(new MemorySink());
  const queue = new PushQueue(storage, () => Promise.reject(new Error("network")), {
    concurrency: 2,
  });

  const result = await queue.enqueue(task("sub-1", "2026-12-11", 1000));
  assertEquals(result.ok, false);
  assertEquals(storage.getRecord("sub-1:2026-12-11")?.status, "failed");

  // A later retry round for the same key must not duplicate a send silently;
  // it goes through the sender again only as an explicit retry (new active
  // window), and still collapses onto the single durable ledger row.
  let retrySends = 0;
  const retryQueue = new PushQueue(
    storage,
    () => {
      retrySends += 1;
      return Promise.resolve();
    },
    { concurrency: 2 },
  );
  const retry = await retryQueue.enqueue(task("sub-1", "2026-12-11", 2000));
  assertEquals(retrySends, 1);
  assertEquals(retry.sent, true);
  assertEquals(storage.listRecords().length, 1, "retry stays on the same ledger row");
  assertEquals(storage.getRecord("sub-1:2026-12-11")?.attempts, 2);
});
