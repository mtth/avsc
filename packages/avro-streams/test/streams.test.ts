import {once} from 'node:events';
import {setTimeout as delay} from 'node:timers/promises';

import * as sut from '@avro/streams';
import * as avro from '@avro/types';
import assert from 'assert';
import stream from 'stream';
import zlib from 'zlib';

import {OrderedQueue} from '../src/common.js';

// Record constructors are generated at runtime.
function recordConstructor<T>(type: avro.Type<T>) {
  return (
    type as avro.Type<T> & {recordConstructor: new (...args: unknown[]) => T}
  ).recordConstructor;
}
const BLOCK_TYPE = sut.BLOCK_TYPE;
const Block = recordConstructor(BLOCK_TYPE);
const HEADER_TYPE = sut.HEADER_TYPE;
const Header = recordConstructor(HEADER_TYPE);
const MAGIC_BYTES = sut.MAGIC_BYTES;
const SYNC = Buffer.from('atokensyncheader');
const {parseType} = avro;
const streams = sut.streams;

const DECODER = new TextDecoder();

suite('containers', () => {
  test('OrderedQueue', () => {
    const seqs = [
      [0],
      [0, 1],
      [0, 1, 2],
      [2, 1, 0],
      [0, 2, 1, 3],
      [1, 3, 2, 4, 0],
      [0, 1, 2, 3],
    ];

    for (const seq of seqs) {
      check(seq);
    }

    function check(seq: number[]) {
      const q = new OrderedQueue();
      expect(q.pop()).toBe(null);
      for (const index of seq) {
        q.push({index});
      }
      for (let i = 0; i < seq.length; i++) {
        const j = q.pop();
        assert.equal(j !== null && j.index, i, seq.join());
      }
    }
  });

  suite('streams', () => {
    suite('RawEncoder', () => {
      const RawEncoder = streams.RawEncoder;

      test('flush once', async () => {
        const t = parseType('int');
        let buf;
        const encoder = new RawEncoder(t).on('data', (chunk) => {
          expect(buf).toBe(undefined);
          buf = chunk;
        });
        const ended = once(encoder, 'end');
        encoder.write(1);
        encoder.write(0);
        encoder.end(-2);
        await ended;
        expect(buf).toEqual(Buffer.from([2, 0, 3]));
      });

      test('write multiple', async () => {
        const t = parseType('int');
        const bufs: Buffer[] = [];
        const encoder = new RawEncoder(t, {batchSize: 1}).on(
          'data',
          (chunk) => {
            bufs.push(chunk);
          }
        );
        const ended = once(encoder, 'end');
        encoder.write(-1);
        encoder.end(1);
        await ended;
        expect(bufs).toEqual([Buffer.from([1]), Buffer.from([2])]);
      });

      test('discard partial writes when a record crosses batches', async () => {
        const encoder = new RawEncoder('string', {batchSize: 4});
        encoder.write('a');
        encoder.end('bc');
        const chunks = await encoder.toArray();
        expect(Buffer.concat(chunks)).toEqual(Buffer.from([2, 97, 4, 98, 99]));
      });

      test('resize', async () => {
        const t = parseType({type: 'fixed', name: 'A', size: 2});
        const data = Buffer.from([48, 18]);
        let buf;
        const encoder = new RawEncoder(t, {batchSize: 1}).on(
          'data',
          (chunk) => {
            expect(buf).toBe(undefined);
            buf = chunk;
          }
        );
        const ended = once(encoder, 'end');
        encoder.write(data);
        encoder.end();
        await ended;
        expect(buf).toEqual(data);
      });

      test('flush when full', async () => {
        const t = parseType({type: 'fixed', name: 'A', size: 2});
        const data = Buffer.from([48, 18]);
        const chunks: Buffer[] = [];
        const encoder = new RawEncoder(t, {batchSize: 2}).on(
          'data',
          (chunk) => {
            chunks.push(chunk);
          }
        );
        const ended = once(encoder, 'end');
        encoder.write(data);
        encoder.write(data);
        encoder.end();
        await ended;
        expect(chunks).toEqual([data, data]);
      });

      test('empty', async () => {
        const t = parseType('int');
        const chunks: Buffer[] = [];
        const encoder = new RawEncoder(t, {batchSize: 2}).on(
          'data',
          (chunk) => {
            chunks.push(chunk);
          }
        );
        const ended = once(encoder, 'end');
        encoder.end();
        await ended;
        expect(chunks).toEqual([]);
      });

      test('missing writer type', () => {
        expect(() => {
          // @ts-expect-error Missing required schema.
          new RawEncoder();
        }).toThrow();
      });

      test('writer type from schema', () => {
        const encoder = new RawEncoder('int');
        expect(avro.isType(encoder['_type'], 'int')).toBeTruthy();
      });

      test('invalid object', async () => {
        const t = parseType('int');
        const encoder = new RawEncoder(t);
        const error = once(encoder, 'error');
        encoder.write('hi');
        await error;
      });
    });

    suite('collection limits', () => {
      const defaultLimit = 10000000;
      const schema = {type: 'array', items: 'int'} as const;

      beforeEach(() => {
        avro.setMaxCollectionItems(2);
      });
      afterEach(() => {
        avro.setMaxCollectionItems(defaultLimit);
      });

      test('raw decoder retries and subsequent values', async () => {
        const values: unknown[] = [];
        const decoder = new streams.RawDecoder(schema).on('data', (val) => {
          values.push(val);
        });
        const ended = once(decoder, 'end');
        decoder.write(Buffer.from([4, 2]));
        decoder.end(Buffer.from([4, 0, 4, 6, 8, 0]));
        await ended;
        expect(values).toEqual([
          [1, 2],
          [3, 4],
        ]);
      });

      test('raw decoder limit error', async () => {
        const decoder = new streams.RawDecoder(schema);
        const error = once(decoder, 'error');
        decoder.resume();
        decoder.end(Buffer.from([6]));
        const [err] = await error;
        expect(/collection item limit exceeded/.test(err.message)).toBeTruthy();
      });

      test('container header limit error', async () => {
        avro.setMaxCollectionItems(0);
        const decoder = new streams.BlockDecoder();
        const error = once(decoder, 'error');
        decoder.end(
          HEADER_TYPE.binaryEncode(
            new Header(
              MAGIC_BYTES,
              {
                'avro.schema': Buffer.from('"int"'),
              },
              SYNC
            )
          )
        );
        const [err] = await error;
        expect(/collection item limit exceeded/.test(err.message)).toBeTruthy();
      });

      test('raw noDecode retries and resets the limit', async () => {
        const buf = Buffer.from([3, 4, 2, 4, 0]);
        const values: unknown[] = [];
        const decoder = new streams.RawDecoder(schema, {noDecode: true}).on(
          'data',
          (val) => {
            values.push(val);
          }
        );
        const ended = once(decoder, 'end');
        decoder.write(buf.slice(0, 3));
        decoder.end(Buffer.concat([buf.slice(3), buf]));
        await ended;
        expect(values).toEqual([buf, buf]);
      });

      test('raw noDecode limit error', async () => {
        const decoder = new streams.RawDecoder(schema, {noDecode: true});
        const error = once(decoder, 'error');
        decoder.resume();
        decoder.end(Buffer.from([6]));
        const [err] = await error;
        expect(/collection item limit exceeded/.test(err.message)).toBeTruthy();
      });

      test('block noDecode preserves map bytes', async () => {
        const t = parseType({type: 'map', values: 'int'});
        const encoder = new streams.BlockEncoder(t);
        const values: unknown[] = [];
        const decoder = encoder
          .pipe(new streams.BlockDecoder({noDecode: true}))
          .on('data', (val) => {
            values.push(val);
          });
        const ended = once(decoder, 'end');
        encoder.end({a: 1});
        await ended;
        expect(values).toEqual([t.binaryEncode({a: 1})]);
      });

      test('block noDecode reports invalid sizes', async () => {
        const decoder = new streams.BlockDecoder({noDecode: true});
        const error = once(decoder, 'error');
        decoder.resume();
        decoder.write(
          HEADER_TYPE.binaryEncode(
            new Header(
              MAGIC_BYTES,
              {
                'avro.schema': Buffer.from(JSON.stringify(schema)),
              },
              SYNC
            )
          )
        );
        decoder.end(
          BLOCK_TYPE.binaryEncode(new Block(1, Buffer.from([1, 1]), SYNC))
        );
        const [err] = await error;
        expect(/invalid collection block size/.test(err.message)).toBeTruthy();
      });

      test('collection limit error fails the pending block write', async () => {
        const header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from(JSON.stringify(schema)),
          },
          SYNC
        );
        const t = parseType(schema);
        const chunk = Buffer.concat([
          HEADER_TYPE.binaryEncode(header),
          BLOCK_TYPE.binaryEncode(
            new Block(1, t.binaryEncode([1, 2, 3]), SYNC)
          ),
          BLOCK_TYPE.binaryEncode(new Block(1, t.binaryEncode([4]), SYNC)),
        ]);
        let writeError, endError, streamError;
        const decoder = new streams.BlockDecoder().on('error', (err) => {
          streamError = err;
        });
        const closed = new Promise((resolve) => {
          decoder.once('close', resolve);
        });
        decoder.write(chunk, (err) => {
          writeError = err;
        });
        decoder.end((err) => {
          endError = err;
        });
        decoder.resume();
        await closed;
        expect(streamError.message).toMatch(/collection item limit exceeded/);
        expect(writeError).toBe(streamError);
        expect(endError).toBe(streamError);
      });

      test('resolved records in the same block', async () => {
        const values: unknown[] = [];
        const encoder = new streams.BlockEncoder(schema);
        const decoder = new streams.BlockDecoder({
          readerSchema: {type: 'array', items: 'long'},
        });
        encoder.pipe(decoder).on('data', (val) => {
          values.push(val);
        });
        const ended = once(decoder, 'end');
        encoder.write([1, 2]);
        encoder.end([3, 4]);
        await ended;
        expect(values).toEqual([
          [1, 2],
          [3, 4],
        ]);
      });
    });

    suite('RawDecoder', () => {
      const RawDecoder = streams.RawDecoder;

      test('single item', async () => {
        const t = parseType('int');
        const objs: unknown[] = [];
        const decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.end(Buffer.from([0]));
        await ended;
        expect(objs).toEqual([0]);
      });

      test('no writer type', () => {
        expect(() => {
          // @ts-expect-error Missing required schema.
          new RawDecoder();
        }).toThrow();
      });

      test('decoding', async () => {
        const t = parseType('int');
        const objs: unknown[] = [];
        const decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.write(Buffer.from([2]));
        decoder.end(Buffer.from([4]));
        await ended;
        expect(objs).toEqual([1, 2]);
      });

      test('no decoding', async () => {
        const t = parseType('int');
        const bufs = [Buffer.from([3]), Buffer.from([124])];
        const objs: unknown[] = [];
        const decoder = new RawDecoder(t, {noDecode: true}).on(
          'data',
          (obj) => {
            objs.push(obj);
          }
        );
        const ended = once(decoder, 'end');
        decoder.write(bufs[0]);
        decoder.end(bufs[1]);
        await ended;
        expect(objs).toEqual(bufs);
      });

      test('write partial', async () => {
        const t = parseType('bytes');
        const objs: unknown[] = [];
        const decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.write(Buffer.from([2]));
        // Let the first read go through (and return null).
        process.nextTick(() => {
          decoder.end(Buffer.from([6]));
        });
        await ended;
        expect(objs).toEqual([Buffer.from([6])]);
      });

      test('read before write', async () => {
        const t = parseType('int');
        const objs: unknown[] = [];
        const decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        await delay(50);
        decoder.end(Buffer.from([2]));
        await ended;
        expect(objs).toEqual([1]);
      });
    });

    suite('BlockEncoder', () => {
      const BlockEncoder = streams.BlockEncoder;

      test('invalid type', () => {
        expect(() => {
          // @ts-expect-error Missing required schema.
          new BlockEncoder();
        }).toThrow();
      });

      test('invalid codec', () => {
        const t = parseType('int');
        expect(() => {
          new BlockEncoder(t, {codec: 'foo'});
        }).toThrow();
      });

      test('invalid metadata', () => {
        const t = parseType('int');
        expect(() => {
          // @ts-expect-error Metadata must contain bytes.
          new BlockEncoder(t, {metadata: {bar: 'foo'}});
        }).toThrow(/invalid metadata/);
      });

      test('invalid object', async () => {
        const t = parseType('int');
        const encoder = new BlockEncoder(t);
        const error = once(encoder, 'error');
        encoder.write('hi');
        await error;
      });

      test('empty eager header', async () => {
        const t = parseType('int');
        const chunks: Buffer[] = [];
        const encoder = new BlockEncoder(t, {writeHeader: true}).on(
          'data',
          (chunk) => {
            chunks.push(chunk);
          }
        );
        const ended = once(encoder, 'end');
        encoder.end();
        await ended;
        expect(chunks.length).toBe(1);
      });

      test('empty lazy header', async () => {
        const t = parseType('int');
        let pushed = false;
        const encoder = new BlockEncoder(t, {omitHeader: false}).on(
          'data',
          () => {
            pushed = true;
          }
        );
        const ended = once(encoder, 'end');
        encoder.end();
        await ended;
        expect(!pushed).toBeTruthy();
      });

      test('empty pipe', async () => {
        const t = parseType('int');
        const rs = new stream.Readable();
        rs._read = function () {
          this.push(null);
        };
        const ws = new stream.Writable();
        const finished = once(ws, 'finish');
        rs.pipe(new BlockEncoder(t)).pipe(ws);
        await finished;
      });

      test('flush on finish', async () => {
        const t = parseType('int');
        const chunks: Buffer[] = [];
        const encoder = new BlockEncoder(t, {
          omitHeader: true,
          syncMarker: SYNC,
        }).on('data', (chunk) => {
          chunks.push(chunk);
        });
        const ended = once(encoder, 'end');
        encoder.write(12);
        encoder.write(0);
        encoder.end(4);
        await ended;
        expect(chunks).toEqual([
          Buffer.from([6]),
          Buffer.from([6]),
          Buffer.from([24, 0, 8]),
          SYNC,
        ]);
      });

      test('flush on finish slow codec', async () => {
        const t = parseType('int');
        let pushed = false;
        const encoder = new BlockEncoder(t, {
          blockSize: 1,
          codec: 'slow',
          codecs: {slow: slowCodec},
          writeHeader: false,
        }).on('data', () => {
          pushed = true;
        });
        const ended = once(encoder, 'end');
        encoder.write(12);
        encoder.end();
        await ended;
        expect(pushed).toBeTruthy();

        function slowCodec(buf, cb) {
          setTimeout(() => {
            cb(null, buf);
          }, 50);
        }
      });

      test('flush when full', async () => {
        const chunks: Buffer[] = [];
        const encoder = new BlockEncoder(parseType('int'), {
          writeHeader: false,
          syncMarker: SYNC,
          blockSize: 2,
        }).on('data', (chunk) => {
          chunks.push(chunk);
        });
        const ended = once(encoder, 'end');
        encoder.write(1);
        encoder.end(64);
        await ended;
        expect(chunks).toEqual([
          Buffer.from([2]),
          Buffer.from([2]),
          Buffer.from([2]),
          SYNC,

          Buffer.from([2]),
          Buffer.from([4]),
          Buffer.from([128, 1]),
          SYNC,
        ]);
      });

      test('resize', async () => {
        const t = parseType({type: 'fixed', size: 8, name: 'Eight'});
        const buf = Buffer.from('abcdefgh');
        const chunks: Buffer[] = [];
        const encoder = new BlockEncoder(t, {
          omitHeader: true,
          syncMarker: SYNC,
          blockSize: 4,
        }).on('data', (chunk) => {
          chunks.push(chunk);
        });
        const ended = once(encoder, 'end');
        encoder.write(buf);
        encoder.end(buf);
        await ended;
        const b1 = Buffer.from([4]);
        const b2 = Buffer.from([32]);
        expect(chunks).toEqual([b1, b2, Buffer.concat([buf, buf]), SYNC]);
      });

      test('compression error', async () => {
        const t = parseType('int');
        const codecs = {
          invalid(_data, cb) {
            cb(new Error('ouch'));
          },
        };
        const encoder = new BlockEncoder(t, {codec: 'invalid', codecs});
        const error = once(encoder, 'error');
        encoder.end(12);
        await error;
      });

      test('write non-canonical schema', async () => {
        const obj = {
          type: 'fixed',
          size: 2,
          name: 'Id',
          doc: 'An id.',
        } as const;
        const id = Buffer.from([1, 2]);
        const ids: Uint8Array[] = [];
        const encoder = new BlockEncoder(obj);
        const decoder = new streams.BlockDecoder()
          .on('metadata', (_type, _codec, header) => {
            const schema = JSON.parse(
              DECODER.decode(header.meta['avro.schema'])
            );
            expect(schema).toEqual(obj); // Check that doc field not stripped.
          })
          .on('data', (id) => {
            ids.push(id);
          });
        const ended = once(decoder, 'end');
        encoder.pipe(decoder);
        encoder.end(id);
        await ended;
        expect(ids).toEqual([id]);
      });
    });

    suite('BlockDecoder', () => {
      const BlockDecoder = streams.BlockDecoder;

      const emptySchema: avro.Schema = {
        type: 'record',
        name: 'Empty',
        fields: [],
      };
      const headerBuf = HEADER_TYPE.binaryEncode(
        new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from(JSON.stringify(emptySchema)),
          },
          SYNC
        )
      );

      function emptyBlock(count) {
        return BLOCK_TYPE.binaryEncode(
          new Block(count, new Uint8Array(0), SYNC)
        );
      }

      [-1, 10000001, 2147483648, 4294967297].forEach((count) => {
        test('invalid block count ' + count, async () => {
          const decoder = new BlockDecoder({
            codecs: {
              null: () => {
                assert.fail('unexpected block');
              },
            },
          });
          const error = once(decoder, 'error');
          decoder.end(Buffer.concat([headerBuf, emptyBlock(count)]));
          const [err] = await error;
          expect(/invalid block count/.test(err.message)).toBeTruthy();
        });
      });

      test('destroy settles a write during decompression', async () => {
        const pending: Parameters<sut.streams.Codec>[1][] = [];
        const errors: Error[] = [];
        const decoder = new BlockDecoder({
          codecs: {
            null: (_data, done) => {
              pending.push(done);
            },
          },
        });
        const closed = once(decoder, 'close');
        const chunk = Buffer.concat([headerBuf, emptyBlock(1), emptyBlock(1)]);
        decoder.write(chunk, (err) => {
          if (err) {
            errors.push(err);
          }
        });
        decoder.destroy();
        await closed;
        expect(pending.length).toBe(2);
        pending[0]!(null, Buffer.alloc(0));
        pending[1]!(new Error('late codec error'));
        expect(errors.length).toBe(1);
        expect(errors[0]!.message).toMatch(/destroyed/);
        expect(decoder.writableLength).toBe(0);
      });

      test('negative block length fails at EOF', async () => {
        const decoder = new BlockDecoder();
        const error = once(decoder, 'error');
        decoder.write(headerBuf);
        decoder.write(Buffer.from([2])); // One record.
        decoder.end(Buffer.from([1]), (err?: Error | null) => {
          expect(err).toBeTruthy(); // Length -1 cannot be completed by another chunk.
        });
        const [err] = await error;
        expect(err.message).toMatch(/invalid block length/);
      });

      test('malformed block length reports a stream error', async () => {
        const decoder = new BlockDecoder();
        const error = once(decoder, 'error');
        const length = new Uint8Array(10);
        length.fill(0x80);
        decoder.write(headerBuf);
        decoder.write(Buffer.concat([Buffer.from([2]), length.slice(0, 9)]));
        decoder.end(length.slice(9));
        const [err] = await error;
        expect(/invalid long encoding/.test(err.message)).toBeTruthy();
      });

      test('split count and queued empty blocks', async () => {
        let n = 0;
        const decoder = new BlockDecoder().on('data', (val) => {
          expect(val).toEqual({});
          expect(++n <= 66).toBeTruthy();
        });
        const ended = once(decoder, 'end');
        const block = emptyBlock(64);
        decoder.write(Buffer.concat([headerBuf, block.slice(0, 1)]));
        decoder.end(
          Buffer.concat([
            block.slice(1),
            emptyBlock(0),
            emptyBlock(2),
            emptyBlock(0),
          ])
        );
        await ended;
        expect(n).toBe(66);
      });

      suite('block count limits', () => {
        const defaultLimit = new BlockDecoder()['_maxBlockCount'];

        afterEach(() => {
          streams.__setMaxBlockCount(defaultLimit);
        });

        test('invalid limits', () => {
          [-1, 0, 1.5, NaN, Infinity, 4503599627370496, '1'].forEach((n) => {
            expect(() => {
              streams.__setMaxBlockCount(n as number);
            }).toThrow();
          });
          expect(new BlockDecoder()['_maxBlockCount']).toBe(defaultLimit);
        });

        test('reject counts above the configured limit', async () => {
          streams.__setMaxBlockCount(2);
          const decoder = new BlockDecoder();
          const error = once(decoder, 'error');
          streams.__setMaxBlockCount(3);
          decoder.end(Buffer.concat([headerBuf, emptyBlock(3)]));
          const [err] = await error;
          expect(/invalid block count/.test(err.message)).toBeTruthy();
        });

        test('reject negative counts at the maximum limit', async () => {
          streams.__setMaxBlockCount(4503599627370495);
          const block = emptyBlock(4503599627370496);
          block[0]! |= 1; // Set the sign bit before rounding can discard it.
          const decoder = new BlockDecoder();
          const error = once(decoder, 'error');
          decoder.end(Buffer.concat([headerBuf, block]));
          const [err] = await error;
          expect(/invalid block count/.test(err.message)).toBeTruthy();
        });

        test('split zero-byte records at the configured limit', async () => {
          streams.__setMaxBlockCount(2);
          const counts: number[] = [];
          let n = 0;
          const encoder = new streams.BlockEncoder(emptySchema);
          const decoder = encoder
            .pipe(new BlockDecoder())
            .on('block', (info) => {
              counts.push(info.valueCount);
            })
            .on('data', () => {
              expect(++n <= 3).toBeTruthy();
            });
          const ended = once(decoder, 'end');
          streams.__setMaxBlockCount(1);
          encoder.write({});
          encoder.write({});
          encoder.end({});
          await ended;
          expect(counts).toEqual([2, 1]);
          expect(n).toBe(3);
        });
      });

      test('malformed header fails the write without retrying', async () => {
        const decoder = new BlockDecoder();
        let writeError;
        const error = once(decoder, 'error');
        decoder.write(
          Buffer.concat([MAGIC_BYTES, Buffer.alloc(10, 0x80)]),
          (err) => {
            writeError = err;
          }
        );
        decoder.end(headerBuf);
        const [err] = await error;
        expect(err.message).toMatch(/invalid long encoding/);
        expect(err).toBe(writeError);
      });

      test('invalid magic bytes', async () => {
        const decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        decoder.write(Buffer.from([0, 3, 2]));
        decoder.write(Buffer.from([1]));
        await error;
      });

      for (const length of [0, 3, MAGIC_BYTES.length, headerBuf.length - 1]) {
        test(`incomplete header at EOF after ${length} bytes`, async () => {
          const decoder = new BlockDecoder();
          const error = once(decoder, 'error');
          if (length) {
            decoder.write(headerBuf.subarray(0, length));
          }
          const endError = await new Promise<Error | null | undefined>(
            (resolve) => {
              decoder.end(resolve);
            }
          );
          expect(endError).toBeTruthy();
          expect(endError!.message).toMatch(/invalid header/);
          const [err] = await error;
          expect(err).toBe(endError);
          expect(!decoder.writableFinished).toBeTruthy();
        });
      }

      test('complete header without blocks', async () => {
        const decoder = new BlockDecoder();
        decoder.write(headerBuf.subarray(0, -1));
        decoder.end(headerBuf.subarray(-1));
        expect(await decoder.toArray()).toEqual([]);
      });

      test('destroy during header decoding', async () => {
        const decoder = new BlockDecoder();
        const closed = once(decoder, 'close');
        decoder.write(MAGIC_BYTES);
        decoder.destroy();
        await closed;
      });

      test('invalid sync marker', async () => {
        const decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        const header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"int"'),
            'avro.codec': Buffer.from('null'),
          },
          SYNC
        );
        decoder.write(HEADER_TYPE.binaryEncode(header));
        decoder.write(Buffer.from([0, 0])); // Empty block.
        decoder.end(Buffer.from('alongerstringthansixteenbytes'));
        await error;
      });

      test('missing codec', async () => {
        const decoder = new BlockDecoder().on('data', () => {});
        const ended = once(decoder, 'end');
        const header = new Header(
          MAGIC_BYTES,
          {'avro.schema': Buffer.from('"int"')},
          SYNC
        );
        decoder.end(HEADER_TYPE.binaryEncode(header));
        await ended;
      });

      test('unknown codec', async () => {
        const decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        const header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"int"'),
            'avro.codec': Buffer.from('"foo"'),
          },
          SYNC
        );
        decoder.end(HEADER_TYPE.binaryEncode(header));
        await error;
      });

      test('invalid schema', async () => {
        const decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        const header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"int2"'),
            'avro.codec': Buffer.from('null'),
          },
          SYNC
        );
        decoder.end(HEADER_TYPE.binaryEncode(header));
        await error;
      });

      test('short header', async () => {
        const vals: unknown[] = [];
        const decoder = new BlockDecoder().on('data', (val) => {
          vals.push(val);
        });
        const ended = once(decoder, 'end');
        const buf = HEADER_TYPE.binaryEncode(
          new Header(MAGIC_BYTES, {'avro.schema': Buffer.from('"int"')}, SYNC)
        );
        decoder.write(buf.subarray(0, 5)); // Part of header.
        decoder.write(buf.subarray(5));
        decoder.write(Buffer.from([2, 2, 4]));
        decoder.write(SYNC);
        decoder.end();
        await ended;
        expect(vals).toEqual([2]);
      });

      test('corrupt data', async () => {
        const type = parseType('string');
        const decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        const header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"string"'),
            'avro.codec': Buffer.from('null'),
          },
          SYNC
        );
        decoder.write(HEADER_TYPE.binaryEncode(header));
        decoder.end(
          BLOCK_TYPE.binaryEncode(
            new Block(
              5,
              Buffer.concat([
                type.binaryEncode('hi'),
                Buffer.from([77]), // Corrupt (negative length).
              ]),
              SYNC
            )
          )
        );
        await error;
      });
    });
  });

  suite('encode & decode', () => {
    test('uncompressed int', async () => {
      const t = parseType('int');
      const objs: unknown[] = [];
      const encoderInfos: unknown[] = [];
      const decoderInfos: unknown[] = [];
      const encoder = new streams.BlockEncoder(t).on('block', (info) => {
        encoderInfos.push(info);
      });
      const decoder = new streams.BlockDecoder()
        .on('block', (info) => {
          decoderInfos.push(info);
        })
        .on('data', (obj) => {
          objs.push(obj);
        });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write(12);
      encoder.write(23);
      encoder.end(48);
      await ended;
      expect(objs).toEqual([12, 23, 48]);
      const infos = [
        {valueCount: 3, rawDataLength: 3, compressedDataLength: 3},
      ];
      expect(encoderInfos).toEqual(infos);
      expect(decoderInfos).toEqual(infos);
    });

    test('uncompressed int non decoded', async () => {
      const t = parseType('int');
      const objs: unknown[] = [];
      const encoder = new streams.BlockEncoder(t);
      const decoder = new streams.BlockDecoder({noDecode: true}).on(
        'data',
        (obj) => {
          objs.push(obj);
        }
      );
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.end(48);
      await ended;
      expect(objs).toEqual([Buffer.from([96])]);
    });

    test('uncompressed int after delay', async () => {
      const t = parseType('int');
      const objs: unknown[] = [];
      const encoder = new streams.BlockEncoder(t);
      const decoder = new streams.BlockDecoder();
      encoder.pipe(decoder);
      encoder.write(12);
      encoder.write(23);
      encoder.end(48);

      await delay(100);
      decoder.on('data', (obj) => {
        objs.push(obj);
      });
      await once(decoder, 'end');
      expect(objs).toEqual([12, 23, 48]);
    });

    test('uncompressed empty record', async () => {
      const t = parseType({type: 'record', name: 'A', fields: []});
      const objs: unknown[] = [];
      const encoder = new streams.BlockEncoder(t);
      const decoder = new streams.BlockDecoder().on('data', (obj) => {
        objs.push(obj);
      });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write({});
      encoder.end({});
      await ended;
      expect(objs).toEqual([{}, {}]);
    });

    test('deflated records', async () => {
      const t = parseType({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'name', type: 'string'},
          {name: 'age', type: 'int'},
        ],
      });
      const Person = recordConstructor(t);
      const p1 = [new Person('Ann', 23), new Person('Bob', 25)];
      const p2: unknown[] = [];
      const encoder = new streams.BlockEncoder(t, {
        codec: 'deflate',
        codecs: {deflate: zlib.deflateRaw},
      });
      const decoder = new streams.BlockDecoder({
        codecs: {deflate: zlib.inflateRaw},
      }).on('data', (obj) => {
        p2.push(obj);
      });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      for (let i = 0, l = p1.length; i < l; i++) {
        encoder.write(p1[i]);
      }
      encoder.end();
      await ended;
      expect(p2).toEqual(p1);
    });

    test('decompression error', async () => {
      const t = parseType('int');
      const codecs = {
        null(_data, cb) {
          cb(new Error('ouch'));
        },
      };
      const encoder = new streams.BlockEncoder(t, {codec: 'null'});
      const decoder = new streams.BlockDecoder({codecs});
      const error = once(decoder, 'error');
      encoder.pipe(decoder);
      encoder.end(1);
      await error;
    });

    test('decompression late read', async () => {
      const chunks: Buffer[] = [];
      const encoder = new streams.BlockEncoder(parseType('int'));
      const decoder = new streams.BlockDecoder();
      encoder.pipe(decoder);
      encoder.end(1);
      decoder.on('data', (chunk) => {
        chunks.push(chunk);
      });
      await once(decoder, 'end');
      expect(chunks).toEqual([1]);
    });

    test('parse hook', async () => {
      const t1 = parseType({type: 'map', values: 'int'});
      const t2 = parseType({
        type: 'array',
        items: {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'name', type: 'string'},
            {name: 'age', type: 'int'},
          ],
        },
      });
      const Person = recordConstructor(
        (t2 as typeof t2 & {itemsType: avro.Type}).itemsType
      );
      const persons: unknown[] = [];
      const encoder = new streams.BlockEncoder(t1);
      const decoder = new streams.BlockDecoder({parseHook}).on(
        'data',
        (val) => {
          persons.push(val);
        }
      );
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write({});
      encoder.write({Ann: 23, Bob: 25});
      encoder.write({Celia: 48});
      encoder.end();

      function parseHook(schema) {
        expect(schema).toEqual(t1.schema());
        return t2;
      }
      await ended;
      expect(persons).toEqual([
        [],
        [new Person('Ann', 23), new Person('Bob', 25)],
        [new Person('Celia', 48)],
      ]);
    });

    test('reader type', async () => {
      const t1 = parseType({
        name: 'Person',
        type: 'record',
        fields: [{name: 'name', type: 'string'}],
      });
      const t2 = parseType({
        name: 'Person',
        type: 'record',
        fields: [
          {name: 'name', type: 'string'},
          {name: 'fullName', aliases: ['name'], type: ['null', 'string']},
          {name: 'age', type: ['null', 'int'], default: null},
        ],
      });
      const persons: unknown[] = [];
      const encoder = new streams.BlockEncoder(t1);
      const decoder = new streams.BlockDecoder({readerSchema: t2}).on(
        'data',
        (val) => {
          persons.push(val);
        }
      );
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write({name: 'Ann'});
      encoder.write({name: 'Jane'});
      encoder.end();
      await ended;
      expect(persons).toEqual([
        {name: 'Ann', fullName: 'Ann', age: null},
        {name: 'Jane', fullName: 'Jane', age: null},
      ]);
    });

    test('ignore serialization error', async () => {
      const data: unknown[] = [];
      let numErrs = 0;
      const encoder = new streams.BlockEncoder('int').on('error', () => {
        numErrs++;
      });
      const decoder = new streams.BlockDecoder().on('data', (val) => {
        data.push(val);
      });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write(1);
      encoder.write('foo');
      encoder.write(2);
      encoder.write(3);
      encoder.write(4.5);
      encoder.end();
      await ended;
      expect(numErrs).toBe(2);
      expect(data).toEqual([1, 2, 3]);
    });

    test('custom type error handler', async () => {
      const okVals: unknown[] = [];
      const badVals: unknown[] = [];
      const encoder = new streams.BlockEncoder('int')
        .removeAllListeners('typeError')
        .on('typeError', (_err, val) => {
          badVals.push(val);
        });
      const decoder = new streams.BlockDecoder().on('data', (val) => {
        okVals.push(val);
      });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write('foo');
      encoder.write(1);
      encoder.write(2);
      encoder.write(5.4);
      encoder.end();
      await ended;
      expect(okVals).toEqual([1, 2]);
      expect(badVals).toEqual(['foo', 5.4]);
    });

    test('metadata', async () => {
      const t = parseType('string');
      const buf = t.binaryEncode('hello');
      let sawBuf = false;
      const objs: unknown[] = [];
      const encoder = new streams.BlockEncoder(t, {metadata: {foo: buf}});
      const decoder = new streams.BlockDecoder()
        .on('metadata', (_type, _codec, header) => {
          expect(header.meta.foo).toEqual(buf);
          sawBuf = true;
        })
        .on('data', (obj) => {
          objs.push(obj);
        });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.end('hi');
      await ended;
      expect(objs).toEqual(['hi']);
      expect(sawBuf).toBeTruthy();
    });

    test('empty block', async () => {
      const t = parseType('int');
      const vals: unknown[] = [];
      const decoder = new streams.BlockDecoder().on('data', (val) => {
        vals.push(val);
      });
      const ended = once(decoder, 'end');
      decoder.write(
        HEADER_TYPE.binaryEncode({
          magic: MAGIC_BYTES,
          meta: {
            'avro.schema': Buffer.from('"int"'),
            'avro.codec': Buffer.from('null'),
          },
          sync: SYNC,
        })
      );
      decoder.write(
        BLOCK_TYPE.binaryEncode({
          count: 1,
          data: t.binaryEncode(1),
          sync: SYNC,
        })
      );
      decoder.write(
        BLOCK_TYPE.binaryEncode({
          count: 0,
          data: Buffer.from([]),
          sync: SYNC,
        })
      );
      decoder.write(
        BLOCK_TYPE.binaryEncode({
          count: 1,
          data: t.binaryEncode(2),
          sync: SYNC,
        })
      );
      decoder.end();
      await ended;
      expect(vals).toEqual([1, 2]);
    });
  });
});
