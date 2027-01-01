import {
  copyFileSync,
  mkdirSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import {argv} from 'node:process';

if (argv.includes('--docs')) {
  for (const file of ['LICENSE', 'README.md']) {
    copyFileSync('../../' + file, file);
  }
} else {
  // Keep runtime code and declarations within the published package.
  rmSync('lib', {recursive: true, force: true});
  rmSync('out/.tsbuildinfo', {force: true});
  for (const name of ['types', 'streams', 'idl']) {
    const source = `../avro-${name}/lib`;
    mkdirSync(`lib/${name}`, {recursive: true});
    for (const file of readdirSync(source)) {
      if (/\.(js|d\.ts)$/.test(file)) {
        copyFileSync(`${source}/${file}`, `lib/${name}/${file}`);
      }
    }
  }

  // Omit the __esModule marker for transpiled CommonJS default imports.
  writeFileSync(
    'lib/index.cjs',
    "module.exports = {...require('./index.js')};\n"
  );
}
