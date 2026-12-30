// Pool starvation probe: hold connections with long queries (the shape of
// reconcile/treasury long scans) and measure whether short lane-style queries
// can still acquire a client. Every pool uses the production 1 s
// connectionTimeoutMillis, so a blocked probe fails exactly the way a lane
// query would.
//
// Usage: node bench/bench-pool.mjs [max...]   (default: 4 8)
// Env: HELD=4 (max long queries held per pool), PROBES=5, HOLD_MS=2000
import { createDatabasePool } from '../src/db.ts';
import { DATABASE_URL, quantiles } from './common.mjs';

const maxes = process.argv.slice(2).map(Number);
const MAXES = maxes.length > 0 ? maxes : [4, 8];
const HELD = Number(process.env.HELD ?? 4);
const PROBES = Number(process.env.PROBES ?? 5);
const HOLD_MS = Number(process.env.HOLD_MS ?? 2000);

async function run(max, held) {
  const pool = createDatabasePool(DATABASE_URL, max);
  try {
    const holders = Array.from({ length: held }, () =>
      pool.query(`SELECT pg_sleep(${HOLD_MS / 1000})`),
    );
    // Let every holder check out its client before probing.
    await new Promise((resolve) => setTimeout(resolve, 150));
    const started = performance.now();
    const probes = await Promise.all(
      Array.from({ length: PROBES }, async () => {
        const began = performance.now();
        try {
          await pool.query('SELECT 1');
          return { ms: performance.now() - began, error: false };
        } catch {
          return { ms: performance.now() - began, error: true };
        }
      }),
    );
    const elapsedMs = performance.now() - started;
    await Promise.allSettled(holders);
    const ok = probes.filter((probe) => !probe.error).map((probe) => probe.ms);
    return {
      max,
      held,
      freeAtStart: max - held,
      probes: PROBES,
      elapsedMs: Number(elapsedMs.toFixed(1)),
      errors: probes.filter((probe) => probe.error).length,
      latencyMs: quantiles(ok),
    };
  } finally {
    await pool.end();
  }
}

const report = [];
for (const max of MAXES) {
  // The realistic overlap: a handful of long scans, always leaving at least
  // one client free so it cannot collapse into the saturation round.
  report.push(await run(max, Math.min(HELD, max - 1)));
  // Saturation: every client is held; the 1 s deadline is the only escape.
  report.push(await run(max, max));
}

console.log(JSON.stringify({ heldDefault: HELD, holdMs: HOLD_MS, runs: report }, null, 2));
