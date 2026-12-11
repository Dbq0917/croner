import { assert, assertEquals } from "@std/assert";
import { test } from "@cross/test";
import { MemorySink, PushStorage } from "../examples/subscription-push/storage.ts";
import { PushQueue } from "../examples/subscription-push/queue.ts";
import type { PushTask } from "../examples/subscription-push/queue.ts";

function task(id: string): PushTask {
  return {
    ledgerRowKey: `${id}:2026-12-11`,
    subscriberId: id,
    timezone: "Asia/Tokyo",
    localDateKey: "2026-12-11",
    plannedAt: Date.UTC(2026, 11, 11, 0, 0, 0),
  };
}

test("SLA: bounded concurrency drains a full round inside the 09:10 window", async () => {
  // Scaled-down model preserving the ratio: 60 subscribers, 20 ms sends,
  // concurrency 3. The full-size equivalent (300 / 200 ms) drains in ~20 s,
  // far inside the ten-minute 09:10 window.
  const subscriberCount = 60;
  const sendMs = 20;
  const concurrency = 3;
  const storage = new PushStorage(new MemorySink());

  const queue = new PushQueue(
    storage,
    () => new Promise((resolve) => setTimeout(resolve, sendMs)),
    { concurrency },
  );

  const start = Date.now();
  const promises: Promise<unknown>[] = [];
  for (let index = 0; index < subscriberCount; index++) {
    promises.push(queue.enqueue(task(`sub-${index}`)));
  }
  await Promise.all(promises);
  const elapsedMs = Date.now() - start;

  // Theoretical lower bound with perfect parallelism.
  const theoreticalMs = (subscriberCount / concurrency) * sendMs;
  assert(elapsedMs < 10 * 60 * 1000, `round finished inside ten minutes, took ${elapsedMs}ms`);
  // Allow scheduling overhead but require it stays close to the lower bound,
  // i.e. no serialized collapse that would blow the 09:10 deadline.
  assert(elapsedMs < theoreticalMs * 1.5, `near-parallel drain, took ${elapsedMs}ms`);
  assertEquals(storage.listRecords().length, subscriberCount);
});
