'use strict';

const {once} = require('node:events');
const {writeFileSync} = require('node:fs');
const {setTimeout: delay} = require('node:timers/promises');

const index = require('../lib'),
  specs = require('@avro/idl'),
  types = require('@avro/types'),
  {isBufferLike, Tap} = require('../../avro-types/lib/utils'),
  assert = require('assert'),
  path = require('path'),
  tmp = require('tmp');

let DPATH = path.join(__dirname, 'fixtures');

suite('index', () => {
  test('createFileDecoder', async () => {
    let n = 0;
    let schema = specs.read(path.join(DPATH, 'Person.avsc'));
    let type = index.parseType(schema);
    const decoder = index.createFileDecoder(path.join(DPATH, 'person-10.avro'));
    const [writerType] = await once(decoder, 'metadata');
    assert.equal(writerType.toString(), type.toString());
    for await (const obj of decoder) {
      n++;
      assert(type.isValid(obj));
    }
    assert.equal(n, 10);
  });

  test('createFileDecoder rejects a truncated header', async () => {
    const file = tmp.fileSync();
    try {
      writeFileSync(file.fd, Buffer.from('Obj\x01'));
      assert.throws(() => index.extractFileHeader(file.name), /invalid header/);
      const decoder = index.createFileDecoder(file.name);
      await assert.rejects(decoder.toArray(), /invalid header/);
    } finally {
      file.removeCallback();
    }
  });

  test('createFileEncoder', async () => {
    let type = types.parseType({
      type: 'record',
      name: 'Person',
      fields: [
        {name: 'name', type: 'string'},
        {name: 'age', type: 'int'},
      ],
    });
    let path = tmp.fileSync().name;
    let encoder = index.createFileEncoder(path, type);
    const finished = once(encoder, 'finish');
    encoder.write({name: 'Ann', age: 32});
    encoder.end({name: 'Bob', age: 33});
    await finished;
    // The encoder finishes before the file stream flushes.
    await delay(50);
    let n = 0;
    for await (const obj of index.createFileDecoder(path)) {
      n++;
      assert(type.isValid(obj));
    }
    assert.equal(n, 2);
  });

  test('extractFileHeader', () => {
    let header;
    let fpath = path.join(DPATH, 'person-10.avro');
    header = index.extractFileHeader(fpath);
    assert(header !== null);
    assert.equal(typeof header.meta['avro.schema'], 'object');
    header = index.extractFileHeader(fpath, {decode: false});
    assert(isBufferLike(header.meta['avro.schema']));
    const defaultLimit = Tap.withCapacity(0).remainingItems;
    types.setMaxCollectionItems(Object.keys(header.meta).length);
    try {
      header = index.extractFileHeader(fpath, {size: 2});
      assert.equal(typeof header.meta['avro.schema'], 'object');
    } finally {
      types.setMaxCollectionItems(defaultLimit);
    }
    header = index.extractFileHeader(path.join(DPATH, 'person-10.avro.raw'));
    assert(header === null);
    header = index.extractFileHeader(
      path.join(DPATH, 'person-10.no-codec.avro')
    );
    assert(header !== null);
  });
});
