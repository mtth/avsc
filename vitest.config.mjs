import {defineConfig} from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    include: ['test/test_*.js', 'packages/*/test/test_*.js'],
    coverage: {
      provider: 'v8',
      include: [
        'lib/**/*.js',
        'packages/*/lib/**/*.js',
        'packages/*/dist/**/*.js',
      ],
      reporter: ['text'],
    },
  },
});
