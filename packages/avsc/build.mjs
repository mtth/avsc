import {copyFileSync, mkdirSync, readdirSync, rmSync} from 'node:fs';
import {argv} from 'node:process';

if (argv.includes('--docs')) {
  for (const file of ['LICENSE', 'README.md']) {
    copyFileSync('../../' + file, file);
  }
} else {
  // Keep runtime code and declarations within the published package.
  rmSync('dist', {recursive: true, force: true});
  rmSync('out/.tsbuildinfo', {force: true});
  for (const name of ['types', 'streams', 'idl']) {
    const source = `../avro-${name}/dist`;
    mkdirSync(`dist/${name}`, {recursive: true});
    for (const file of readdirSync(source)) {
      if (/\.(js|d\.ts)$/.test(file)) {
        copyFileSync(`${source}/${file}`, `dist/${name}/${file}`);
      }
    }
  }
  for (const file of ['platform.js', 'md5.js']) {
    copyFileSync('../avro-types/lib/' + file, 'dist/types/' + file);
  }
}
