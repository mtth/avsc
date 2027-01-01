'use strict';

// Compare built checkouts in separate processes with the same --random-seed.
const assert = require('node:assert/strict');
const {once} = require('node:events');
const {readFileSync} = require('node:fs');
const {resolve} = require('node:path');
const {parseArgs} = require('node:util');

const {
  values: {target},
} = parseArgs({options: {target: {type: 'string'}}});
const {parseType, streams} = target
  ? require(resolve(target))
  : require('../../packages/avsc');
const user = JSON.parse(
  readFileSync(resolve(__dirname, 'schemas/User.avsc'), 'utf8')
);
const pet = {
  type: 'record',
  name: 'Pet',
  fields: [
    {name: 'id', type: 'int'},
    {name: 'name', type: 'string'},
  ],
};

async function measure(count, batch) {
  const rates = [];
  for (let i = 0; i < 8; i++) {
    const start = performance.now();
    let n = 0;
    do {
      await batch();
      n += count;
    } while (performance.now() - start < 100);
    if (i) {
      rates.push((n * 1000) / (performance.now() - start));
    }
  }
  return Math.round(rates.sort((a, b) => a - b)[3]);
}

async function run(schema) {
  const type = parseType(schema);
  const count = schema === user ? 8192 : 65536;
  const values = Array.from({length: 256}, (_, i) => {
    if (schema === 'int') {
      return i;
    }
    return schema === pet ? {id: i, name: 'Hello world ' + i} : type.random();
  });
  const batch = Buffer.concat(values.map((v) => type.binaryEncode(v)));
  const raw = Buffer.concat(Array(count / values.length).fill(batch));
  // Keep raw batches aligned to whole values even on older encoders.
  const batchSize =
    Math.max(1, Math.floor(65536 / batch.length)) * batch.length;

  for (const block of [false, true]) {
    const chunks = [];
    async function encode(save = false) {
      const encoder = block
        ? new streams.BlockEncoder(type, {syncMarker: Buffer.alloc(16)})
        : new streams.RawEncoder(type, {batchSize});
      const ended = once(encoder, 'end');
      encoder.on('data', (buf) => {
        if (save) {
          chunks.push(buf);
        }
      });
      for (let i = 0; i < count; i++) {
        if (!encoder.write(values[i % values.length])) {
          await once(encoder, 'drain');
        }
      }
      encoder.end();
      await ended;
    }
    await encode(true);
    const bytes = Buffer.concat(chunks);
    if (!block) {
      assert.deepEqual(bytes, raw);
    }
    async function decode(noDecode) {
      const decoder = block
        ? new streams.BlockDecoder({noDecode})
        : new streams.RawDecoder(type, {noDecode});
      const ended = once(decoder, 'end');
      let seen = 0;
      decoder.on('data', (v) => {
        seen += noDecode ? v.length : 1;
      });
      for (let i = 0; i < bytes.length; i += 65536) {
        if (!decoder.write(bytes.subarray(i, i + 65536))) {
          await once(decoder, 'drain');
        }
      }
      decoder.end();
      await ended;
      assert.equal(seen, noDecode ? raw.length : count);
    }
    const write = await measure(count, encode);
    const read = await measure(count, () => decode(false));
    const skip = await measure(count, () => decode(true));
    console.log(
      [schema.name || schema, block ? 'block' : 'raw', write, read, skip].join(
        '\t'
      )
    );
  }
}

async function main() {
  console.log('Schema\tStream\tEncode/s\tDecode/s\tnoDecode/s');
  for (const schema of ['int', pet, user]) {
    await run(schema);
  }
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
