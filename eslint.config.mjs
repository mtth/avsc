import typescript, {javascript} from '@mtth/eslint-plugin';
import {defineConfig} from 'eslint/config';
import globals from 'globals';

export default defineConfig(
  {ignores: ['coverage/**', 'packages/*/out/**', 'packages/*/lib/**']},
  {files: ['**/*.{js,mjs,cjs}'], extends: [javascript]},
  {files: ['packages/*/**/*.ts', 'vitest.*.ts'], extends: [typescript]},
  {
    files: ['scripts/**/*.js'],
    languageOptions: {sourceType: 'commonjs', globals: globals.node},
  },
  {
    files: ['**/*.js'],
    rules: {'no-new-func': 'error', 'no-loop-func': 'error'},
  }
);
