import {defineConfig} from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    include: ['test/*.test.{js,ts}'],
    coverage: {
      provider: 'v8',
      reportsDirectory: 'out/coverage',
      include: ['lib/**/*.js', 'dist/**/*.js'],
      exclude: ['dist/{idl,streams,types}/**'],
      reporter: ['text', 'json-summary'],
    },
  },
});
