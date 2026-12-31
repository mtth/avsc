import {defineConfig} from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    include: ['packages/*/test/test_*.js'],
    coverage: {
      provider: 'v8',
      include: ['packages/*/lib/**/*.js', 'packages/*/dist/**/*.js'],
      reporter: ['text'],
    },
  },
});
