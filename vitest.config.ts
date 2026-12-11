import { defineConfig } from 'vitest/config';

// tests/setup.ts defaults DATABASE_URL_TEST for local runs. Test files run
// sequentially: several suites share the local Postgres database and mutate
// schema state (migrations.test tears tables down mid-file), so parallel file
// workers would interleave TRUNCATEs with a down migration.
export default defineConfig({
  test: {
    setupFiles: ['tests/setup.ts'],
    fileParallelism: false,
    // The DB pools use statement_timeout = 5s. An async wait for a lane write
    // or an abandoned recompute run must be allowed at least one statement
    // timeout plus scheduling margin; 15s leaves room for the 6s helper wait
    // and the 10s recompute settle wait.
    testTimeout: 15_000,
    coverage: {
      provider: 'v8',
      reporter: ['text-summary', 'json-summary', 'html'],
      include: ['src/**/*.ts'],
      thresholds: {
        lines: 88.44,
        functions: 88.65,
        branches: 78.27,
        statements: 86.11,
        'src/metrics/derive.ts': {
          lines: 95,
          functions: 95,
        },
      },
    },
  },
});
