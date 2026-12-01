// Pacing contract (spec §12): all lanes in one process share ONE row-write
// budget, and the budget clock starts at the first write — not at round start —
// so minutes of Graph reading cannot accrue into an unbounded write burst.
import { afterEach, describe, expect, it, vi } from 'vitest';

import { createPacer, createSharedWritePacer } from '../src/pacing.ts';

afterEach(() => {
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
    // Ten minutes of reading before the first write must not grant a burst.
    vi.advanceTimersByTime(10 * 60_000);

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
});
