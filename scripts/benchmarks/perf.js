#!/usr/bin/env node

'use strict';

const assert = require('node:assert/strict');
const {createHash} = require('node:crypto');
const {readdirSync, readFileSync} = require('node:fs');
const {basename, resolve} = require('node:path');
const {parseArgs} = require('node:util');
const avro = require('../../packages/avsc');

const {values: options, positionals} = parseArgs({
  allowPositionals: true,
  options: {
    target: {type: 'string'},
    wrap: {type: 'boolean', short: 'w', default: false},
  },
});
const target = options.target ? require(resolve(options.target)) : avro;
// Older versions require Buffer methods when decoding strings and bytes.
const parse = target.parseType ?? target.Type.forSchema;
const encodeMethod = target.parseType ? 'binaryEncode' : 'toBuffer';
const decodeMethod = target.parseType ? 'binaryDecode' : 'fromBuffer';
const needsBuffer = Buffer.isBuffer(parse('int')[encodeMethod](0));
const schemaDir = resolve(__dirname, 'schemas');
const paths = positionals.length
  ? positionals
  : readdirSync(schemaDir)
      .filter((name) => name.endsWith('.avsc'))
      .sort()
      .map((name) => resolve(schemaDir, name));
const digest = createHash('sha256');

function measure(batch) {
  const start = performance.now();
  let elapsed;
  let count = 0;
  do {
    count += batch();
    elapsed = performance.now() - start;
  } while (elapsed < 100);
  return (count * 1000) / elapsed;
}

function median(batch) {
  measure(batch); // Warm up before collecting samples.
  const rates = Array.from({length: 5}, () => measure(batch));
  return Math.round(rates.sort((a, b) => a - b)[2]);
}

console.log('| Schema | fromBuffer | toBuffer | isValid |');
console.log('| --- | ---: | ---: | ---: |');
for (const path of paths) {
  const schema = JSON.parse(readFileSync(path, 'utf8'));
  const opts = {wrapUnions: options.wrap};
  // Generate wire data with the checkout, even when measuring another version.
  const source = avro.parseType(schema, opts);
  const type = parse(schema, opts);
  const buffers = Array.from({length: 1000}, () => {
    const bytes = source.binaryEncode(source.random());
    return needsBuffer ? Buffer.from(bytes) : bytes;
  });
  const values = buffers.map((buffer) => {
    digest.update(buffer);
    const value = type[decodeMethod](buffer);
    assert(type.isValid(value));
    assert.deepEqual(type[encodeMethod](value), buffer);
    return value;
  });

  const decode = median(() => {
    for (const buffer of buffers) {
      if (type[decodeMethod](buffer) === undefined) {
        throw new Error('Decoding failed');
      }
    }
    return buffers.length;
  });
  const encode = median(() => {
    for (const value of values) {
      if (!type[encodeMethod](value).length) {
        throw new Error('Encoding failed');
      }
    }
    return values.length;
  });
  const validate = median(() => {
    for (const value of values) {
      if (!type.isValid(value)) {
        throw new Error('Validation failed');
      }
    }
    return values.length;
  });
  console.log(
    `| ${basename(path, '.avsc')} | ${decode} | ${encode} | ${validate} |`
  );
}
console.error('Input SHA-256:', digest.digest('hex'));
