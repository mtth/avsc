import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import console from 'node:console';
import {createHash} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {argv} from 'node:process';
import {setTimeout as wait} from 'node:timers/promises';

const registry = 'https://registry.npmjs.org';

function checkPackage(dir, name, version) {
  const file = join(dir, `avro-${name}-${version}.tgz`);
  const read = (path) => execFileSync('tar', ['-xOf', file, 'package/' + path]);
  const pkg = JSON.parse(read('package.json'));
  assert.equal(pkg.name, '@avro/' + name);
  assert.equal(pkg.version, version);
  assert(!pkg.private);
  assert.deepEqual(pkg.publishConfig, {access: 'public', tag: 'next'});
  assert.deepEqual(
    pkg.dependencies ?? {},
    name === 'types' ? {} : {'@avro/types': version}
  );
  assert(read('README.md').length);
  assert(read('LICENSE').length);
  return {name: pkg.name, file};
}

async function metadata(name) {
  const response = await globalThis.fetch(
    `${registry}/${name.replace('/', '%2f')}`
  );
  assert(response.ok, `${name}: registry returned ${response.status}`);
  return response.json();
}

// Check the entire batch before uploading anything. A previous attempt may
// already have published some packages, which npm will never let us replace.
async function publish(packages, version) {
  const pending = [];
  for (const {name, file} of packages) {
    const info = await metadata(name);
    const {latest, next} = info['dist-tags'];
    const existing = info.versions[version];
    assert.match(latest, /^1\./);
    if (next) {
      assert.match(next, /^6\.0\.0-beta\.[1-9]\d*$/);
      assert(
        Number(next.split('.').at(-1)) <= Number(version.split('.').at(-1)),
        `${name}@next is already at ${next}`
      );
    }
    if (existing) {
      const digest = createHash('sha512').update(readFileSync(file));
      assert.equal(
        existing.dist.integrity,
        'sha512-' + digest.digest('base64')
      );
      assert.equal(next, version);
      console.log(`Already published ${name}@${version}`);
    } else {
      pending.push({name, file, latest});
    }
  }

  for (const {name, file, latest} of pending) {
    execFileSync(
      'npm',
      [
        'publish',
        file,
        '--registry',
        registry,
        '--ignore-scripts',
        '--access',
        'public',
        '--tag',
        'next',
      ],
      {stdio: 'inherit'}
    );
    // Allow time for the registry to serve the new metadata.
    for (let attempt = 0; ; attempt++) {
      const tags = (await metadata(name))['dist-tags'];
      assert.equal(tags.latest, latest);
      if (tags.next === version) {
        break;
      }
      assert(attempt < 5, `${name}@next still points to ${tags.next}`);
      await wait(2000);
    }
  }
}

const [, , dir, mode, tag] = argv;
const publishing = mode === '--publish';
assert(publishing || mode === undefined);
if (publishing) {
  assert.match(tag, /^v6\.0\.0-beta\.[1-9]\d*$/);
}
const version = publishing
  ? tag.slice(1)
  : JSON.parse(readFileSync('packages/avro-types/package.json')).version;
const packages = ['types', 'idl', 'streams'].map((name) =>
  checkPackage(dir, name, version)
);
if (publishing) {
  await publish(packages, version);
}
