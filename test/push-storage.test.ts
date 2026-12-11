import { assertEquals } from "@std/assert";
import { test } from "@cross/test";
import { MemorySink, PushStorage } from "../examples/subscription-push/storage.ts";

test("push storage: watermark only moves forward and survives rehydration", async () => {
  const sink = new MemorySink();
  const storage = new PushStorage(sink);

  assertEquals(storage.getWatermark(), null);

  await storage.advanceWatermark(1000);
  await storage.advanceWatermark(3000);
  await storage.advanceWatermark(2000); // stale, must be ignored
  assertEquals(storage.getWatermark(), 3000);

  const reloaded = new PushStorage(sink);
  assertEquals(reloaded.getWatermark(), 3000);
});

test("push storage: concurrent upserts on one key produce exactly one row", async () => {
  const storage = new PushStorage(new MemorySink());

  // Simulate the incident: six rounds (plus a duplicate burst) all landing
  // on the same subscriber/local-day ledger row at once.
  const upserts = Array.from({ length: 7 }, (_, index) =>
    storage.upsertDelivery("sub-1", "2026-12-11", "Asia/Tokyo", 1000 * (index + 1)));
  const results = await Promise.all(upserts);

  const created = results.filter((result) => result.created);
  assertEquals(created.length, 1, "only the first upsert creates a row");

  const records = storage.listRecords();
  assertEquals(records.length, 1, "the ledger holds one row, not seven");
  assertEquals(records[0].attempts, 7, "all seven attempts are counted on that row");
  assertEquals(records[0].plannedAt, 1000, "the original planned time is preserved");
});

test("push storage: different subscribers and different days stay separate rows", async () => {
  const storage = new PushStorage(new MemorySink());

  await storage.upsertDelivery("sub-1", "2026-12-11", "Asia/Tokyo", 1000);
  await storage.upsertDelivery("sub-2", "2026-12-11", "Asia/Tokyo", 1000);
  await storage.upsertDelivery("sub-1", "2026-12-12", "Asia/Tokyo", 2000);

  assertEquals(storage.listRecords().length, 3);
  assertEquals(storage.getRecord("sub-1:2026-12-11")?.attempts, 1);
});

test("push storage: status transitions are durable across reload", async () => {
  const sink = new MemorySink();
  const storage = new PushStorage(sink);
  await storage.upsertDelivery("sub-1", "2026-12-11", "Asia/Tokyo", 1000);
  await storage.markStatus("sub-1:2026-12-11", "delivered", 1500);

  const reloaded = new PushStorage(sink);
  assertEquals(reloaded.getRecord("sub-1:2026-12-11")?.status, "delivered");
});
