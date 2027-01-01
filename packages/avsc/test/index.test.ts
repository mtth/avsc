import {once} from 'node:events';
import {writeFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {setTimeout as delay} from 'node:timers/promises';

import * as specs from '@avro/idl';
import * as types from '@avro/types';
import * as sut from 'avsc';
import path from 'path';
import tmp from 'tmp';

// Inspect the same CommonJS module instance used by the packaged entry point.
const {isBufferLike, Tap}: typeof import('../dist/types/utils.js') =
  createRequire(__filename)('../dist/types/utils.js');

const DPATH = path.join(__dirname, 'fixtures');

suite('index', () => {
  test('createFileDecoder', async () => {
    let n = 0;
    const schema = specs.read(path.join(DPATH, 'Person.avsc'));
    const type = sut.parseType(schema as sut.Schema);
    const decoder = sut.createFileDecoder(path.join(DPATH, 'person-10.avro'));
    const [writerType] = await once(decoder, 'metadata');
    expect(writerType.toString()).toBe(type.toString());
    for await (const obj of decoder) {
      n++;
      expect(type.isValid(obj)).toBeTruthy();
    }
    expect(n).toBe(10);
  });

  test('createFileDecoder rejects a truncated header', async () => {
    const file = tmp.fileSync();
    try {
      writeFileSync(file.fd, Buffer.from('Obj\x01'));
      expect(() => sut.extractFileHeader(file.name)).toThrow(/invalid header/);
      const decoder = sut.createFileDecoder(file.name);
      await expect(decoder.toArray()).rejects.toThrow(/invalid header/);
    } finally {
      file.removeCallback();
    }
  });

  test('createFileEncoder', async () => {
    const type = types.parseType({
      type: 'record',
      name: 'Person',
      fields: [
        {name: 'name', type: 'string'},
        {name: 'age', type: 'int'},
      ],
    });
    const path = tmp.fileSync().name;
    const encoder = sut.createFileEncoder(path, type);
    const finished = once(encoder, 'finish');
    encoder.write({name: 'Ann', age: 32});
    encoder.end({name: 'Bob', age: 33});
    await finished;
    // The encoder finishes before the file stream flushes.
    await delay(50);
    let n = 0;
    for await (const obj of sut.createFileDecoder(path)) {
      n++;
      expect(type.isValid(obj)).toBeTruthy();
    }
    expect(n).toBe(2);
  });

  test('extractFileHeader', () => {
    let header;
    const fpath = path.join(DPATH, 'person-10.avro');
    header = sut.extractFileHeader(fpath);
    expect(header !== null).toBeTruthy();
    expect(typeof header.meta['avro.schema']).toBe('object');
    header = sut.extractFileHeader(fpath, {decode: false});
    expect(isBufferLike(header.meta['avro.schema'])).toBeTruthy();
    const defaultLimit = Tap.withCapacity(0).remainingItems;
    sut.setMaxCollectionItems(Object.keys(header.meta).length);
    try {
      header = sut.extractFileHeader(fpath, {size: 2});
      expect(typeof header.meta['avro.schema']).toBe('object');
    } finally {
      sut.setMaxCollectionItems(defaultLimit);
    }
    header = sut.extractFileHeader(path.join(DPATH, 'person-10.avro.raw'));
    expect(header === null).toBeTruthy();
    header = sut.extractFileHeader(path.join(DPATH, 'person-10.no-codec.avro'));
    expect(header !== null).toBeTruthy();
  });
});
