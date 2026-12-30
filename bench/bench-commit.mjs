// Commit/fsync latency: 300 autocommit inserts with synchronous_commit on and
// off. The difference is the disk's fsync cost, the number that decides whether
// per-verse writes or batched writes are appropriate for the target box.
import { Client, DATABASE_URL, quantiles, requireDestructive } from './common.mjs';

requireDestructive('bench-commit creates and drops a probe table');

const client = new Client({ connectionString: DATABASE_URL });
await client.connect();
await client.query('DROP TABLE IF EXISTS commit_probe');
await client.query('CREATE TABLE commit_probe (id serial PRIMARY KEY, v int)');

const result = { database: DATABASE_URL.replace(/:[^:@/]+@/, ':***@'), modes: {} };
for (const mode of ['on', 'off']) {
  await client.query(`SET synchronous_commit = ${mode}`);
  const latencies = [];
  for (let i = 0; i < 300; i++) {
    const t0 = performance.now();
    await client.query('INSERT INTO commit_probe (v) VALUES ($1)', [i]);
    latencies.push(performance.now() - t0);
  }
  result.modes[mode] = {
    ...quantiles(latencies),
    // Mean is the useful number for fsync duty cycle; p50/p95 show the tail.
    mean: Number((latencies.reduce((a, b) => a + b, 0) / latencies.length).toFixed(2)),
  };
}

await client.query('DROP TABLE commit_probe');
await client.end();
console.log(JSON.stringify(result));
