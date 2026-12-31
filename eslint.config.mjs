import typescript, {javascript} from '@mtth/eslint-plugin';
import {defineConfig} from 'eslint/config';
import globals from 'globals';

export default defineConfig(
  {ignores: ['coverage/**', 'packages/*/dist/**', 'etc/scripts/dist']},
  {files: ['**/*.{js,mjs,cjs}', 'etc/scripts/*'], extends: [javascript]},
  {files: ['types/**/*.ts', 'packages/*/**/*.ts'], extends: [typescript]},
  {
    files: [
      'lib/**/*.js',
      'packages/*/{lib,test}/**/*.js',
      'test/**/*.js',
      'etc/**/*.js',
      'etc/scripts/*',
    ],
    languageOptions: {sourceType: 'commonjs', globals: globals.node},
  },
  {
    files: ['test/**/*.js', 'packages/*/test/**/*.js'],
    languageOptions: {globals: globals.vitest},
  },
  {
    files: ['**/*.js', 'etc/scripts/*'],
    rules: {'no-new-func': 'error', 'no-loop-func': 'error'},
  }
);
