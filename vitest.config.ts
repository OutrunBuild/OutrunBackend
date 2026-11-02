import { defineConfig } from 'vitest/config';

// tests/setup.ts defaults DATABASE_URL_TEST for local runs; all other vitest
// behavior stays at defaults.
export default defineConfig({
  test: {
    setupFiles: ['tests/setup.ts'],
  },
});
