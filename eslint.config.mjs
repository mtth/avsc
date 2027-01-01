import typescript, {javascript} from '@mtth/eslint-plugin';
import {defineConfig} from 'eslint/config';
import globals from 'globals';

export default defineConfig(
  {ignores: ['coverage/**', 'packages/*/out/**', 'packages/*/dist/**']},
  {files: ['**/*.{js,mjs,cjs}'], extends: [javascript]},
  {files: ['packages/*/**/*.ts', 'vitest.config.ts'], extends: [typescript]},
  {
    files: ['packages/*/{lib,test}/**/*.js', 'scripts/**/*.js'],
    languageOptions: {sourceType: 'commonjs', globals: globals.node},
  },
  {
    files: ['packages/*/test/**/*.js'],
    languageOptions: {globals: globals.vitest},
  },
  {
    files: ['**/*.js'],
    rules: {'no-new-func': 'error', 'no-loop-func': 'error'},
  }
);
