import assert from 'node:assert/strict';
import {cpSync, readdirSync, readFileSync} from 'node:fs';
import {createRequire, isBuiltin} from 'node:module';
import {dirname, join} from 'node:path';
import {argv} from 'node:process';

import ts from 'typescript';

const require = createRequire(import.meta.url);
const consumer = argv[2];
const name = argv[3];
const path = join('node_modules', name);
const root = join(consumer, path);
const manifest = require(join(root, 'package.json'));
for (const key of [
  'dependencies',
  'optionalDependencies',
  'peerDependencies',
  'bundledDependencies',
  'bundleDependencies',
]) {
  const deps = manifest[key];
  assert(deps !== true && !Object.keys(deps ?? {}).length, key);
}
const lock = require(join(consumer, 'package-lock.json'));
assert.deepEqual(Object.keys(lock.packages).sort(), ['', path]);

// Only allow private imports with verified targets.
const aliases = name === 'avsc' ? ['types', 'streams', 'idl'] : [];
const lib = name === 'avsc' ? './lib/types' : './lib';
assert.equal(manifest.name, name);
assert.deepEqual(Object.keys(manifest.exports), ['.']);
assert.deepEqual(manifest.imports['#hash'], {
  node: lib + '/hash.node.js',
  default: lib + '/hash.portable.js',
});
if (name === 'avsc') {
  assert(!manifest.private);
  const avro = createRequire(join(consumer, 'package.json'))('avsc');
  assert.equal(avro.parseType('int').typeName, 'int');
  assert(!('__esModule' in avro));
  for (const file of ['README.md', 'LICENSE']) {
    assert(readFileSync(join(root, file)).length, file);
  }
  for (const alias of aliases) {
    assert.equal(manifest.imports[`#${alias}`], `./lib/${alias}/index.js`);
  }
}
for (const file of readdirSync(root, {recursive: true})) {
  assert(!file.split('/').includes('node_modules'), file);
  if (!/\.([cm]?js|d\.ts)$/.test(file)) {
    continue;
  }
  const source = readFileSync(join(root, file), 'utf8');
  const {importedFiles} = ts.preProcessFile(source, true, true);
  for (const {fileName} of importedFiles) {
    const local =
      /^\.\.?\//.test(fileName) &&
      join(dirname(file), fileName).split('/')[0] !== '..';
    assert(
      fileName === '#hash' ||
        aliases.some((alias) => fileName === `#${alias}`) ||
        isBuiltin(fileName) ||
        local,
      `${file} imports ${fileName}`
    );
  }
}

if (name === 'avsc') {
  // Give tsc only the Node declarations and their dependency. Keep both out of
  // the runtime module search path and avoid symlinks back into the checkout.
  const node = require.resolve('@types/node/package.json');
  const undici = createRequire(node).resolve('undici-types/package.json');
  cpSync(dirname(node), join(consumer, 'types/node'), {recursive: true});
  cpSync(dirname(undici), join(consumer, 'types/node_modules/undici-types'), {
    recursive: true,
  });
}
