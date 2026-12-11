import { assertEquals } from "@std/assert";
import { test } from "@cross/test";
import {
  bucketByLocalDate,
  ledgerKey,
  localDateKey,
} from "../examples/subscription-push/time-buckets.ts";

// 2026-12-11T00:30:00Z — Tokyo is already on Dec 11 (09:30 local), while
// New York is still on Dec 10 (19:30 local the previous day).
const INSTANT_MS = Date.UTC(2026, 11, 11, 0, 30, 0);

test("time buckets: the same instant maps to different local dates by zone", () => {
  assertEquals(localDateKey(INSTANT_MS, "Asia/Tokyo"), "2026-12-11");
  assertEquals(localDateKey(INSTANT_MS, "America/New_York"), "2026-12-10");
  assertEquals(localDateKey(INSTANT_MS, "UTC"), "2026-12-11");
});

test("time buckets: half-hour offset zones bucket on the correct local day", () => {
  // 2026-12-11T15:00Z → Adelaide (UTC+10:30 in summer) is 2026-12-12 01:30.
  const instant = Date.UTC(2026, 11, 11, 15, 0, 0);
  assertEquals(localDateKey(instant, "Australia/Adelaide"), "2026-12-12");
});

test("time buckets: subscribers are grouped by their own local calendar day", () => {
  const subscribers = [
    { id: "tokyo", timezone: "Asia/Tokyo" },
    { id: "ny", timezone: "America/New_York" },
    { id: "tokyo-2", timezone: "Asia/Tokyo" },
  ];
  const buckets = bucketByLocalDate(subscribers, INSTANT_MS);

  assertEquals(buckets.size, 2);
  assertEquals(buckets.get("2026-12-11")?.map((s) => s.id), ["tokyo", "tokyo-2"]);
  assertEquals(buckets.get("2026-12-10")?.map((s) => s.id), ["ny"]);
});

test("time buckets: ledger key is stable per subscriber/day pair", () => {
  assertEquals(ledgerKey("tokyo", "2026-12-11"), "tokyo:2026-12-11");
  // Two rounds on the same local day resolve to the same key.
  assertEquals(
    ledgerKey("tokyo", localDateKey(INSTANT_MS, "Asia/Tokyo")),
    ledgerKey("tokyo", localDateKey(INSTANT_MS + 60_000, "Asia/Tokyo")),
  );
});
