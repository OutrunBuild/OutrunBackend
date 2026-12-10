import { defineConfig } from 'vitest/config';

// tests/setup.ts defaults DATABASE_URL_TEST for local runs. Test files run
// sequentially: several suites share the local Postgres database and mutate
// schema state (migrations.test tears tables down mid-file), so parallel file
// workers would interleave TRUNCATEs with a down migration.
export default defineConfig({
  test: {
    setupFiles: ['tests/setup.ts'],
    fileParallelism: false,
    coverage: {
      provider: 'v8',
      reporter: ['text-summary', 'json-summary', 'html'],
      include: ['src/**/*.ts'],
    },
  },
});
