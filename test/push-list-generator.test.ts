import { assertEquals, assertRejects } from "@std/assert";
import { test } from "@cross/test";
import {
  DEFAULT_MEMORY_CAP_BYTES,
  generatePushList,
  MemoryCapExceededError,
  type MemoryMeter,
} from "../examples/subscription-push/list-generator.ts";

function subscribers(count: number) {
  return Array.from({ length: count }, (_, index) => ({
    id: `sub-${index}`,
    timezone: "Asia/Tokyo",
  }));
}

test("list generator: emits batches of the configured size", async () => {
  const chunkSizes: number[] = [];
  const stream = generatePushList(
    subscribers(1200),
    (subscriber) => ({
      subscriberId: subscriber.id,
      timezone: subscriber.timezone,
      localDateKey: "2026-12-11",
      payload: "x".repeat(100),
      byteSize: 100,
    }),
    { batchSize: 500 },
  );

  let total = 0;
  for await (const chunk of stream) {
    chunkSizes.push(chunk.entries.length);
    total += chunk.entries.length;
  }

  assertEquals(chunkSizes, [500, 500, 200]);
  assertEquals(total, 1200);
});

test("list generator: aborts before crossing the 180 MB cap", async () => {
  // Deterministic meter that pretends each entry retains a large payload.
  let fakeUsed = 0;
  const meter: MemoryMeter = { usedBytes: () => fakeUsed };
  const entryBytes = 40 * 1024 * 1024; // 40 MB per rendered entry

  const stream = generatePushList(
    subscribers(10),
    (subscriber) => {
      fakeUsed += entryBytes;
      return {
        subscriberId: subscriber.id,
        timezone: subscriber.timezone,
        localDateKey: "2026-12-11",
        payload: "x",
        byteSize: entryBytes,
      };
    },
    { batchSize: 100, meter, memoryCapBytes: DEFAULT_MEMORY_CAP_BYTES },
  );

  await assertRejects(
    async () => {
      for await (const _chunk of stream) {
        // consume until the cap trips
      }
    },
    MemoryCapExceededError,
  );
});

test("list generator: default cap is 180 MB", () => {
  assertEquals(DEFAULT_MEMORY_CAP_BYTES, 180 * 1024 * 1024);
});
