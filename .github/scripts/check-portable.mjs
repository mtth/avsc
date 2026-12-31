import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {join} from 'node:path';
import {cwd} from 'node:process';
import {TextDecoder, TextEncoder} from 'node:util';
import {runInNewContext} from 'node:vm';

import {rolldown} from 'rolldown';

const require = createRequire(join(cwd(), 'package.json'));
const portable = require('@avro/types');
assert.equal(portable.Type.forSchema('int').fingerprint('sha256').length, 32);

const bundle = await rolldown({
  input: 'portable.ts',
  platform: 'browser',
  onLog(level, log, handler) {
    handler(level === 'warn' ? 'error' : level, log);
  },
});
try {
  const {output} = await bundle.generate({format: 'iife'});
  assert.equal(output.length, 1);
  runInNewContext(output[0].code, {TextDecoder, TextEncoder});
} finally {
  await bundle.close();
}
