import { assertEquals } from "@std/assert";
import { test } from "@cross/test";
import { MemorySink, PushStorage } from "../examples/subscription-push/storage.ts";
import { PushScheduler, type SchedulerOptions } from "../examples/subscription-push/scheduler.ts";
import type { ListEntry } from "../examples/subscription-push/list-generator.ts";
import type { PushTask } from "../examples/subscription-push/queue.ts";
import type { Subscriber } from "../examples/subscription-push/time-buckets.ts";

const DAY_MS = 24 * 60 * 60 * 1000;

interface FakeTimer {
  callback: () => void;
  dueAt: number;
}

/**
 * Deterministic harness: a controllable clock plus a timer queue whose
 * callbacks only fire when the test advances the clock. No real waiting.
 */
function harness() {
  let now = Date.UTC(2026, 11, 1, 0, 0, 0);
  const timers: FakeTimer[] = [];

  const options: SchedulerOptions = {
    timezone: "Asia/Tokyo",
    now: () => now,
    setTimer: (callback, delayMs) => {
      const timer: FakeTimer = { callback, dueAt: now + delayMs };
      timers.push(timer);
      return timer as unknown as ReturnType<typeof setTimeout>;
    },
    clearTimer: (handle) => {
      const timer = handle as unknown as FakeTimer;
      const index = timers.indexOf(timer);
      if (index >= 0) timers.splice(index, 1);
    },
  };

  return {
    options,
    get now() {
      return now;
    },
    setNow(value: number) {
      now = value;
    },
    async advance(ms: number) {
      now += ms;
      const due = timers.filter((timer) => timer.dueAt <= now);
      for (const timer of due) timers.splice(timers.indexOf(timer), 1);
      for (const timer of due) timer.callback();
      // The round callback re-arms a timer at the tail of an async chain
      // (storage tx, queue, list generation). Pump microtasks until a fresh
      // future timer appears, so the next clock jump can't double-fire.
      for (let i = 0; i < 100 && timers.length === 0; i++) {
        await Promise.resolve();
      }
    },
    pendingTimers: timers,
  };
}

function makeSubscribers(count: number, zone = "Asia/Tokyo"): Subscriber[] {
  return Array.from({ length: count }, (_, index) => ({
    id: `sub-${index}`,
    timezone: zone,
  }));
}

function render(subscriber: Subscriber, dateKey: string): ListEntry {
  const payload = `report for ${subscriber.id} on ${dateKey}`;
  return {
    subscriberId: subscriber.id,
    timezone: subscriber.timezone,
    localDateKey: dateKey,
    payload,
    byteSize: payload.length,
  };
}

test("scheduler: six missed rounds after downtime are all replayed, zero missing", async () => {
  const clock = harness();
  const storage = new PushStorage(new MemorySink());
  const subscribers = makeSubscribers(5);
  const sentPlannedAt: number[] = [];

  const scheduler = new PushScheduler(
    storage,
    () => subscribers,
    render,
    async (task: PushTask) => {
      sentPlannedAt.push(task.plannedAt);
    },
    clock.options,
  );

  // Seed the watermark as if the last successful round was six days ago.
  const lastGood = Date.UTC(2026, 11, 5, 0, 0, 0); // Tokyo 09:00 = 00:00Z
  await storage.advanceWatermark(lastGood);

  // Machine comes back on Dec 11, having skipped Dec 6..11 (six rounds).
  clock.setNow(Date.UTC(2026, 11, 11, 3, 0, 0));
  const replayed = await scheduler.replayMissedRounds();

  assertEquals(replayed, 6, "all six missed rounds come back");
  assertEquals(storage.getWatermark(), Date.UTC(2026, 11, 11, 0, 0, 0));

  // Every subscriber has exactly one ledger row per local day, six days.
  const records = storage.listRecords();
  assertEquals(records.length, 5 * 6, "no subscriber/day pair is missing");
  assertEquals(records.every((record) => record.attempts === 1), true, "no duplicates");

  // Each round's planned instant was actually pushed.
  const uniqueRounds = new Set(sentPlannedAt);
  assertEquals(uniqueRounds.size, 6);

  scheduler.stop();
});

test("scheduler: a second replay after another crash resumes without duplicates", async () => {
  const clock = harness();
  const sink = new MemorySink();
  const storage = new PushStorage(sink);
  const subscribers = makeSubscribers(3);

  const build = () =>
    new PushScheduler(
      new PushStorage(sink),
      () => subscribers,
      render,
      async () => {},
      clock.options,
    );

  await storage.advanceWatermark(Date.UTC(2026, 11, 5, 0, 0, 0));
  clock.setNow(Date.UTC(2026, 11, 8, 3, 0, 0));
  const first = build();
  assertEquals(await first.replayMissedRounds(), 3); // Dec 6, 7, 8
  first.stop();

  // Simulate another crash two days later, rehydrating from the same sink.
  clock.setNow(Date.UTC(2026, 11, 10, 3, 0, 0));
  const second = build();
  assertEquals(await second.replayMissedRounds(), 2); // Dec 9, 10 only
  second.stop();

  const records = new PushStorage(sink).listRecords();
  assertEquals(records.length, 3 * 5, "five distinct days, one row each");
  assertEquals(records.every((record) => record.attempts === 1), true);
});

test("scheduler: next-run display matches the armed timer within two seconds", async () => {
  const clock = harness();
  const storage = new PushStorage(new MemorySink());
  const scheduler = new PushScheduler(
    storage,
    () => makeSubscribers(2),
    render,
    async () => {},
    clock.options,
  );

  clock.setNow(Date.UTC(2026, 11, 11, 1, 0, 0)); // 10:00 Tokyo, after today's round
  await scheduler.start();

  const displayed = scheduler.getNextRun()!.getTime();
  const armed = clock.pendingTimers[0].dueAt;
  assertEquals(Math.abs(displayed - armed), 0, "display and timer target are identical");
  assertEquals(displayed, Date.UTC(2026, 11, 12, 0, 0, 0), "next round is tomorrow 09:00 Tokyo");

  scheduler.stop();
});

test("scheduler: no accumulated drift across thirty daily rounds", async () => {
  const clock = harness();
  const storage = new PushStorage(new MemorySink());
  const firedAt: number[] = [];

  const scheduler = new PushScheduler(
    storage,
    () => makeSubscribers(2),
    render,
    async (task) => {
      firedAt.push(task.plannedAt);
    },
    clock.options,
  );

  // Start just before the first round. The slow list build is modeled by
  // advancing the clock 2.5 minutes inside each loop after the timer fires;
  // re-arming is anchored to the planned occurrence, so future rounds stay
  // exactly on 09:00 regardless of how long processing took.
  clock.setNow(Date.UTC(2026, 11, 1, 0, 0, 0) - 1000);
  await scheduler.start();

  for (let day = 0; day < 30; day++) {
    const expectedRound = Date.UTC(2026, 11, 1 + day, 0, 0, 0);
    // Re-arming happens at the tail of the previous round's async work, so
    // wait until exactly one timer (this round's) is registered before
    // moving the clock, otherwise a jump could land before arming completes.
    while (clock.pendingTimers.length !== 1) {
      await Promise.resolve();
    }
    clock.setNow(expectedRound + 500);
    await clock.advance(0);
    // Processing a round takes 2.5 minutes of wall clock.
    clock.setNow(clock.now + 150_000);
  }
  await scheduler.drained();

  assertEquals(firedAt.length, 30 * 2, "two subscribers per round, thirty rounds");
  // Every round fired at its planned instant — the last one is not 3.14h late.
  const uniqueRounds = [...new Set(firedAt)].sort((a, b) => a - b);
  assertEquals(uniqueRounds.length, 30, "thirty distinct planned instants");
  for (let day = 0; day < 30; day++) {
    assertEquals(uniqueRounds[day], Date.UTC(2026, 11, 1 + day, 0, 0, 0));
  }
  const lastDisplay = scheduler.getNextRun()!.getTime();
  assertEquals(
    Math.abs(lastDisplay - (Date.UTC(2026, 11, 31, 0, 0, 0))),
    0,
    "displayed next run still lands exactly on the planned 09:00 slot",
  );

  scheduler.stop();
});

test("scheduler: overlap is queued, not skipped — six rounds all execute", async () => {
  const clock = harness();
  const storage = new PushStorage(new MemorySink());
  let peakConcurrent = 0;
  let inFlight = 0;
  let sends = 0;

  const scheduler = new PushScheduler(
    storage,
    () => makeSubscribers(1),
    render,
    () => {
      inFlight += 1;
      peakConcurrent = Math.max(peakConcurrent, inFlight);
      sends += 1;
      return new Promise<void>((resolve) => {
        setTimeout(() => {
          inFlight -= 1;
          resolve();
        }, 2);
      });
    },
    { ...clock.options, concurrency: 1 },
  );

  await storage.advanceWatermark(Date.UTC(2026, 11, 5, 0, 0, 0));
  clock.setNow(Date.UTC(2026, 11, 11, 3, 0, 0));
  await scheduler.replayMissedRounds();
  await scheduler.drained();

  assertEquals(sends, 6, "all six rounds executed — none skipped by a protect flag");
  assertEquals(peakConcurrent, 1, "overlap is prevented, never two senders at once");
  assertEquals(storage.listRecords().length, 6, "six distinct local-day rows");

  scheduler.stop();
});

test("scheduler: Tokyo and New York subscribers bucket onto their own local dates", async () => {
  const clock = harness();
  const storage = new PushStorage(new MemorySink());
  const scheduler = new PushScheduler(
    storage,
    () => [
      { id: "tokyo", timezone: "Asia/Tokyo" },
      { id: "ny", timezone: "America/New_York" },
    ],
    render,
    async () => {},
    clock.options,
  );

  // Round instant 2026-12-11T00:30Z: Tokyo is Dec 11, New York is Dec 10.
  const plannedAt = Date.UTC(2026, 11, 11, 0, 30, 0);
  await scheduler.dispatchRound(plannedAt);

  assertEquals(storage.getRecord("tokyo:2026-12-11")?.timezone, "Asia/Tokyo");
  assertEquals(storage.getRecord("ny:2026-12-10")?.timezone, "America/New_York");
  assertEquals(storage.listRecords().length, 2);

  scheduler.stop();
});

test("scheduler: day constant is 24 hours", () => {
  assertEquals(DAY_MS, 86_400_000);
});
