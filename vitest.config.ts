import {defineConfig} from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    setupFiles: ['../../vitest.setup.ts'],
    include: ['test/*.test.ts'],
    coverage: {
      provider: 'v8',
      reportsDirectory: 'out/coverage',
      include: ['src/**/*.ts', 'lib/**/*.js', 'dist/**/*.js'],
      exclude: ['dist/{idl,streams,types}/**'],
      reporter: ['text', 'json-summary'],
    },
  },
});
