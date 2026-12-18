import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    testTimeout: 120_000,
    hookTimeout: 30_000,
    // Os testes usam o mesmo banco; rodamos um arquivo por vez para não se atrapalharem.
    fileParallelism: false,
  },
});
