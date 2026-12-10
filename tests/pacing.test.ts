// Pacing contract: all lanes in one process share ONE row-write
// budget, and the budget clock starts at the first write — not at round start —
// so minutes of Graph reading cannot accrue into an unbounded write burst.
import { afterEach, describe, expect, it, vi } from 'vitest';

import { createPacer, createSharedWritePacer } from '../src/pacing.ts';

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe('shared write pacer', () => {
  it('hands the same limiter to every lane on the same rate', () => {
    expect(createSharedWritePacer(500)).toBe(createSharedWritePacer(500));
    expect(createSharedWritePacer(250)).not.toBe(createSharedWritePacer(500));
  });

  it('disables pacing for non-positive rates without sharing a no-op', async () => {
    const first = createSharedWritePacer(0);
    const second = createSharedWritePacer(0);
    expect(first).not.toBe(second);
    // A disabled pacer arms no timer at all. Resolving is not proof on its own:
    // Node truncates setTimeout(Infinity) to 1 ms, so an unguarded pacer also
    // resolves — after a real (1 ms) wait.
    const setTimeoutSpy = vi.spyOn(globalThis, 'setTimeout');
    await expect(first.pace(1_000_000)).resolves.toBeUndefined();
    expect(setTimeoutSpy).not.toHaveBeenCalled();
    setTimeoutSpy.mockRestore();
  });

  it('starts the clock at the first write, not at construction', async () => {
    vi.useFakeTimers();
    // 10 rows/s == 100ms per row.
    const pacer = createPacer(10);
    // Ten minutes of reading before the first write must not grant a burst:
    // the first call is immediate, and the next one pays its own slot.
    vi.advanceTimersByTime(10 * 60_000);

    await pacer.pace(1);

    let done = false;
    const pending = pacer.pace(1).then(() => {
      done = true;
    });
    await vi.advanceTimersByTimeAsync(0);
    expect(done).toBe(false);
    await vi.advanceTimersByTimeAsync(100);
    await pending;
    expect(done).toBe(true);
  });

  it('charges only the part of a slot the write did not spend', async () => {
    vi.useFakeTimers();
    const pacer = createPacer(10); // 100ms per row
    await pacer.pace(1);
    vi.advanceTimersByTime(40); // the write took 40ms of its 100ms slot
    let done = false;
    const pending = pacer.pace(1).then(() => {
      done = true;
    });
    await vi.advanceTimersByTimeAsync(59);
    expect(done).toBe(false);
    await vi.advanceTimersByTimeAsync(2);
    await pending;
    expect(done).toBe(true);
  });

  it('does not queue a small write behind a large call’s whole budget', async () => {
    vi.useFakeTimers();
    const pacer = createPacer(100); // 10ms per row; one 32-row slice is 320ms
    await pacer.pace(1); // the first write is immediate and arms the schedule
    let bigDone = false;
    let smallDone = false;
    // 128 rows would be a 1280ms slot if reserved whole.
    const big = pacer.pace(128).then(() => {
      bigDone = true;
    });
    const small = pacer.pace(1).then(() => {
      smallDone = true;
    });
    await vi.advanceTimersByTimeAsync(329);
    expect(smallDone).toBe(false);
    // The small write holds the slot right after the first slice.
    await vi.advanceTimersByTimeAsync(1);
    expect(smallDone).toBe(true);
    expect(bigDone).toBe(false);
    await vi.runAllTimersAsync();
    expect(bigDone).toBe(true);
    await Promise.all([big, small]);
  });

  it('runs the budget on the monotonic clock: a wall-clock step grants no burst', async () => {
    // 50 rows/s == 20ms per row, on real timers: the first row is immediate,
    // the next two pay their slots, so three rows take >= 40ms in total.
    const pacer = createPacer(50);
    const startedAt = performance.now();
    await pacer.pace(1);
    // An NTP correction or a VM resume between two writes: the wall clock jumps an hour.
    const wallNow = Date.now();
    vi.spyOn(Date, 'now').mockReturnValue(wallNow + 60 * 60_000);
    await pacer.pace(1);
    await pacer.pace(1);
    expect(performance.now() - startedAt).toBeGreaterThanOrEqual(35); // 2 paced rows = 40ms
  });

  it('aborts a pacing wait with the lane shutdown signal', async () => {
    const pacer = createPacer(1); // 10 rows = a 10s slot
    await pacer.pace(10); // the first slot is immediate
    const controller = new AbortController();
    const pending = pacer.pace(10, controller.signal);
    controller.abort();
    await expect(pending).rejects.toBeDefined();
  });
});
