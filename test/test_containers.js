'use strict';

const {once} = require('node:events');
const {setTimeout: delay} = require('node:timers/promises');

let containers = require('../lib/containers'),
  types = require('../lib/types'),
  assert = require('assert'),
  buffer = require('buffer'),
  stream = require('stream'),
  zlib = require('zlib');

let Buffer = buffer.Buffer;
let BLOCK_TYPE = containers.BLOCK_TYPE;
let Block = BLOCK_TYPE.recordConstructor;
let HEADER_TYPE = containers.HEADER_TYPE;
let Header = HEADER_TYPE.recordConstructor;
let MAGIC_BYTES = containers.MAGIC_BYTES;
let SYNC = Buffer.from('atokensyncheader');
let Type = types.Type;
let streams = containers.streams;
let builtins = types.builtins;

const DECODER = new TextDecoder();

suite('containers', () => {
  suite('streams', () => {
    suite('RawEncoder', () => {
      let RawEncoder = streams.RawEncoder;

      test('flush once', async () => {
        let t = Type.forSchema('int');
        let buf;
        let encoder = new RawEncoder(t).on('data', (chunk) => {
          assert.strictEqual(buf, undefined);
          buf = chunk;
        });
        const ended = once(encoder, 'end');
        encoder.write(1);
        encoder.write(0);
        encoder.end(-2);
        await ended;
        assert.deepEqual(buf, Buffer.from([2, 0, 3]));
      });

      test('write multiple', async () => {
        let t = Type.forSchema('int');
        let bufs = [];
        let encoder = new RawEncoder(t, {batchSize: 1}).on('data', (chunk) => {
          bufs.push(chunk);
        });
        const ended = once(encoder, 'end');
        encoder.write(-1);
        encoder.end(1);
        await ended;
        assert.deepEqual(bufs, [Buffer.from([1]), Buffer.from([2])]);
      });

      test('resize', async () => {
        let t = Type.forSchema({type: 'fixed', name: 'A', size: 2});
        let data = Buffer.from([48, 18]);
        let buf;
        let encoder = new RawEncoder(t, {batchSize: 1}).on('data', (chunk) => {
          assert.strictEqual(buf, undefined);
          buf = chunk;
        });
        const ended = once(encoder, 'end');
        encoder.write(data);
        encoder.end();
        await ended;
        assert.deepEqual(buf, data);
      });

      test('flush when full', async () => {
        let t = Type.forSchema({type: 'fixed', name: 'A', size: 2});
        let data = Buffer.from([48, 18]);
        let chunks = [];
        let encoder = new RawEncoder(t, {batchSize: 2}).on('data', (chunk) => {
          chunks.push(chunk);
        });
        const ended = once(encoder, 'end');
        encoder.write(data);
        encoder.write(data);
        encoder.end();
        await ended;
        assert.deepEqual(chunks, [data, data]);
      });

      test('empty', async () => {
        let t = Type.forSchema('int');
        let chunks = [];
        let encoder = new RawEncoder(t, {batchSize: 2}).on('data', (chunk) => {
          chunks.push(chunk);
        });
        const ended = once(encoder, 'end');
        encoder.end();
        await ended;
        assert.deepEqual(chunks, []);
      });

      test('missing writer type', () => {
        assert.throws(() => {
          new RawEncoder();
        });
      });

      test('writer type from schema', () => {
        let encoder = new RawEncoder('int');
        assert(encoder._type instanceof builtins.IntType);
      });

      test('invalid object', async () => {
        let t = Type.forSchema('int');
        let encoder = new RawEncoder(t);
        const error = once(encoder, 'error');
        encoder.write('hi');
        await error;
      });
    });

    suite('collection limits', () => {
      const {Tap} = require('../lib/utils');
      const defaultLimit = Tap.withCapacity(0).remainingItems;
      const schema = {type: 'array', items: 'int'};

      beforeEach(() => {
        Type.__setMaxCollectionItems(2);
      });
      afterEach(() => {
        Type.__setMaxCollectionItems(defaultLimit);
      });

      test('raw decoder retries and subsequent values', async () => {
        const values = [];
        const decoder = new streams.RawDecoder(schema).on('data', (val) => {
          values.push(val);
        });
        const ended = once(decoder, 'end');
        decoder.write(Buffer.from([4, 2]));
        decoder.end(Buffer.from([4, 0, 4, 6, 8, 0]));
        await ended;
        assert.deepEqual(values, [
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
        assert(/collection item limit exceeded/.test(err.message));
      });

      test('container header limit error', async () => {
        Type.__setMaxCollectionItems(0);
        const decoder = new streams.BlockDecoder();
        const error = once(decoder, 'error');
        decoder.end(
          new Header(
            MAGIC_BYTES,
            {
              'avro.schema': Buffer.from('"int"'),
            },
            SYNC
          ).toBuffer()
        );
        const [err] = await error;
        assert(/collection item limit exceeded/.test(err.message));
      });

      test('raw noDecode retries and resets the limit', async () => {
        const buf = Buffer.from([3, 4, 2, 4, 0]);
        const values = [];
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
        assert.deepEqual(values, [buf, buf]);
      });

      test('raw noDecode limit error', async () => {
        const decoder = new streams.RawDecoder(schema, {noDecode: true});
        const error = once(decoder, 'error');
        decoder.resume();
        decoder.end(Buffer.from([6]));
        const [err] = await error;
        assert(/collection item limit exceeded/.test(err.message));
      });

      test('block noDecode preserves map bytes', async () => {
        const t = Type.forSchema({type: 'map', values: 'int'});
        const encoder = new streams.BlockEncoder(t);
        const values = [];
        const decoder = encoder
          .pipe(new streams.BlockDecoder({noDecode: true}))
          .on('data', (val) => {
            values.push(val);
          });
        const ended = once(decoder, 'end');
        encoder.end({a: 1});
        await ended;
        assert.deepEqual(values, [t.toBuffer({a: 1})]);
      });

      test('block noDecode reports invalid sizes', async () => {
        const decoder = new streams.BlockDecoder({noDecode: true});
        const error = once(decoder, 'error');
        decoder.resume();
        decoder.write(
          new Header(
            MAGIC_BYTES,
            {
              'avro.schema': Buffer.from(JSON.stringify(schema)),
            },
            SYNC
          ).toBuffer()
        );
        decoder.end(new Block(1, Buffer.from([1, 1]), SYNC).toBuffer());
        const [err] = await error;
        assert(/invalid collection block size/.test(err.message));
      });

      test('collection limit error fails the pending block write', async () => {
        const header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from(JSON.stringify(schema)),
          },
          SYNC
        );
        const t = Type.forSchema(schema);
        const chunk = Buffer.concat([
          header.toBuffer(),
          new Block(1, t.toBuffer([1, 2, 3]), SYNC).toBuffer(),
          new Block(1, t.toBuffer([4]), SYNC).toBuffer(),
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
        assert.match(streamError.message, /collection item limit exceeded/);
        assert.strictEqual(writeError, streamError);
        assert.strictEqual(endError, streamError);
      });

      test('resolved records in the same block', async () => {
        const values = [];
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
        assert.deepEqual(values, [
          [1, 2],
          [3, 4],
        ]);
      });
    });

    suite('RawDecoder', () => {
      let RawDecoder = streams.RawDecoder;

      test('single item', async () => {
        let t = Type.forSchema('int');
        let objs = [];
        let decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.end(Buffer.from([0]));
        await ended;
        assert.deepEqual(objs, [0]);
      });

      test('no writer type', () => {
        assert.throws(() => {
          new RawDecoder();
        });
      });

      test('decoding', async () => {
        let t = Type.forSchema('int');
        let objs = [];
        let decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.write(Buffer.from([2]));
        decoder.end(Buffer.from([4]));
        await ended;
        assert.deepEqual(objs, [1, 2]);
      });

      test('no decoding', async () => {
        let t = Type.forSchema('int');
        let bufs = [Buffer.from([3]), Buffer.from([124])];
        let objs = [];
        let decoder = new RawDecoder(t, {noDecode: true}).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.write(bufs[0]);
        decoder.end(bufs[1]);
        await ended;
        assert.deepEqual(objs, bufs);
      });

      test('write partial', async () => {
        let t = Type.forSchema('bytes');
        let objs = [];
        let decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        decoder.write(Buffer.from([2]));
        // Let the first read go through (and return null).
        process.nextTick(() => {
          decoder.end(Buffer.from([6]));
        });
        await ended;
        assert.deepEqual(objs, [Buffer.from([6])]);
      });

      test('read before write', async () => {
        let t = Type.forSchema('int');
        let objs = [];
        let decoder = new RawDecoder(t).on('data', (obj) => {
          objs.push(obj);
        });
        const ended = once(decoder, 'end');
        await delay(50);
        decoder.end(Buffer.from([2]));
        await ended;
        assert.deepEqual(objs, [1]);
      });
    });

    suite('BlockEncoder', () => {
      let BlockEncoder = streams.BlockEncoder;

      test('invalid type', () => {
        assert.throws(() => {
          new BlockEncoder();
        });
      });

      test('invalid codec', () => {
        let t = Type.forSchema('int');
        assert.throws(() => {
          new BlockEncoder(t, {codec: 'foo'});
        });
      });

      test('invalid metadata', () => {
        let t = Type.forSchema('int');
        assert.throws(() => {
          new BlockEncoder(t, {metadata: {bar: 'foo'}});
        }, /invalid metadata/);
      });

      test('invalid object', async () => {
        let t = Type.forSchema('int');
        let encoder = new BlockEncoder(t);
        const error = once(encoder, 'error');
        encoder.write('hi');
        await error;
      });

      test('empty eager header', async () => {
        let t = Type.forSchema('int');
        let chunks = [];
        let encoder = new BlockEncoder(t, {writeHeader: true}).on(
          'data',
          (chunk) => {
            chunks.push(chunk);
          }
        );
        const ended = once(encoder, 'end');
        encoder.end();
        await ended;
        assert.equal(chunks.length, 1);
      });

      test('empty lazy header', async () => {
        let t = Type.forSchema('int');
        let pushed = false;
        let encoder = new BlockEncoder(t, {omitHeader: false}).on(
          'data',
          () => {
            pushed = true;
          }
        );
        const ended = once(encoder, 'end');
        encoder.end();
        await ended;
        assert(!pushed);
      });

      test('empty pipe', async () => {
        let t = Type.forSchema('int');
        let rs = new stream.Readable();
        rs._read = function () {
          this.push(null);
        };
        let ws = new stream.Writable();
        const finished = once(ws, 'finish');
        rs.pipe(new BlockEncoder(t)).pipe(ws);
        await finished;
      });

      test('flush on finish', async () => {
        let t = Type.forSchema('int');
        let chunks = [];
        let encoder = new BlockEncoder(t, {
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
        assert.deepEqual(chunks, [
          Buffer.from([6]),
          Buffer.from([6]),
          Buffer.from([24, 0, 8]),
          SYNC,
        ]);
      });

      test('flush on finish slow codec', async () => {
        let t = Type.forSchema('int');
        let pushed = false;
        let encoder = new BlockEncoder(t, {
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
        assert(pushed);

        function slowCodec(buf, cb) {
          setTimeout(() => {
            cb(null, buf);
          }, 50);
        }
      });

      test('flush when full', async () => {
        let chunks = [];
        let encoder = new BlockEncoder(Type.forSchema('int'), {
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
        assert.deepEqual(chunks, [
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
        let t = Type.forSchema({type: 'fixed', size: 8, name: 'Eight'});
        let buf = Buffer.from('abcdefgh');
        let chunks = [];
        let encoder = new BlockEncoder(t, {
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
        let b1 = Buffer.from([4]);
        let b2 = Buffer.from([32]);
        assert.deepEqual(chunks, [b1, b2, Buffer.concat([buf, buf]), SYNC]);
      });

      test('compression error', async () => {
        let t = Type.forSchema('int');
        let codecs = {
          invalid: function (data, cb) {
            cb(new Error('ouch'));
          },
        };
        let encoder = new BlockEncoder(t, {codec: 'invalid', codecs});
        const error = once(encoder, 'error');
        encoder.end(12);
        await error;
      });

      test('write non-canonical schema', async () => {
        let obj = {type: 'fixed', size: 2, name: 'Id', doc: 'An id.'};
        let id = Buffer.from([1, 2]);
        let ids = [];
        let encoder = new BlockEncoder(obj);
        let decoder = new streams.BlockDecoder()
          .on('metadata', (type, codec, header) => {
            let schema = JSON.parse(DECODER.decode(header.meta['avro.schema']));
            assert.deepEqual(schema, obj); // Check that doc field not stripped.
          })
          .on('data', (id) => {
            ids.push(id);
          });
        const ended = once(decoder, 'end');
        encoder.pipe(decoder);
        encoder.end(id);
        await ended;
        assert.deepEqual(ids, [id]);
      });
    });

    suite('BlockDecoder', () => {
      let BlockDecoder = streams.BlockDecoder;

      const emptySchema = {type: 'record', name: 'Empty', fields: []};
      const headerBuf = new Header(
        MAGIC_BYTES,
        {
          'avro.schema': Buffer.from(JSON.stringify(emptySchema)),
        },
        SYNC
      ).toBuffer();

      function emptyBlock(count) {
        return new Block(count, new Uint8Array(0), SYNC).toBuffer();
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
          assert(/invalid block count/.test(err.message));
        });
      });

      test('destroy settles a write during decompression', async () => {
        const pending = [];
        const errors = [];
        const decoder = new BlockDecoder({
          codecs: {
            null: (data, done) => {
              pending.push(done);
            },
          },
        });
        const closed = once(decoder, 'close');
        const chunk = Buffer.concat([headerBuf, emptyBlock(1), emptyBlock(1)]);
        decoder.write(chunk, (err) => {
          errors.push(err);
        });
        decoder.destroy();
        await closed;
        assert.strictEqual(pending.length, 2);
        pending[0](null, Buffer.alloc(0));
        pending[1](new Error('late codec error'));
        assert.strictEqual(errors.length, 1);
        assert.match(errors[0].message, /destroyed/);
        assert.strictEqual(decoder.writableLength, 0);
      });

      test('negative block length fails at EOF', async () => {
        const decoder = new BlockDecoder();
        const error = once(decoder, 'error');
        decoder.write(headerBuf);
        decoder.write(Buffer.from([2])); // One record.
        decoder.end(Buffer.from([1]), (err) => {
          assert(err); // Length -1 cannot be completed by another chunk.
        });
        const [err] = await error;
        assert.match(err.message, /invalid block length/);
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
        assert(/invalid long encoding/.test(err.message));
      });

      test('split count and queued empty blocks', async () => {
        let n = 0;
        const decoder = new BlockDecoder().on('data', (val) => {
          assert.deepEqual(val, {});
          assert(++n <= 66);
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
        assert.strictEqual(n, 66);
      });

      suite('block count limits', () => {
        const defaultLimit = new BlockDecoder()._maxBlockCount;

        afterEach(() => {
          streams.__setMaxBlockCount(defaultLimit);
        });

        test('invalid limits', () => {
          [-1, 0, 1.5, NaN, Infinity, 4503599627370496, '1'].forEach((n) => {
            assert.throws(() => {
              streams.__setMaxBlockCount(n);
            });
          });
          assert.strictEqual(new BlockDecoder()._maxBlockCount, defaultLimit);
        });

        test('reject counts above the configured limit', async () => {
          streams.__setMaxBlockCount(2);
          const decoder = new BlockDecoder();
          const error = once(decoder, 'error');
          streams.__setMaxBlockCount(3);
          decoder.end(Buffer.concat([headerBuf, emptyBlock(3)]));
          const [err] = await error;
          assert(/invalid block count/.test(err.message));
        });

        test('reject negative counts at the maximum limit', async () => {
          streams.__setMaxBlockCount(4503599627370495);
          const block = emptyBlock(4503599627370496);
          block[0] |= 1; // Set the sign bit before rounding can discard it.
          const decoder = new BlockDecoder();
          const error = once(decoder, 'error');
          decoder.end(Buffer.concat([headerBuf, block]));
          const [err] = await error;
          assert(/invalid block count/.test(err.message));
        });

        test('split zero-byte records at the configured limit', async () => {
          streams.__setMaxBlockCount(2);
          const counts = [];
          let n = 0;
          const encoder = new streams.BlockEncoder(emptySchema);
          const decoder = encoder
            .pipe(new BlockDecoder())
            .on('block', (info) => {
              counts.push(info.valueCount);
            })
            .on('data', () => {
              assert(++n <= 3);
            });
          const ended = once(decoder, 'end');
          streams.__setMaxBlockCount(1);
          encoder.write({});
          encoder.write({});
          encoder.end({});
          await ended;
          assert.deepEqual(counts, [2, 1]);
          assert.strictEqual(n, 3);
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
        assert.match(err.message, /invalid long encoding/);
        assert.strictEqual(err, writeError);
      });

      test('invalid magic bytes', async () => {
        let decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        decoder.write(Buffer.from([0, 3, 2]));
        decoder.write(Buffer.from([1]));
        await error;
      });

      [
        ['empty input', null],
        ['short magic bytes', Buffer.from('Obj')],
        ['magic bytes only', Buffer.from([79, 98, 106, 1])],
        ['truncated header', headerBuf.subarray(0, headerBuf.length - 1)],
      ].forEach(([name, chunk]) => {
        test(`invalid header on EOF (${name})`, async () => {
          const decoder = new BlockDecoder();
          let endError;
          let gotEnd = false;
          const error = once(decoder, 'error');
          decoder.on('end', () => {
            gotEnd = true;
          });
          if (chunk) {
            decoder.end(chunk, (err) => {
              endError = err;
            });
          } else {
            decoder.end((err) => {
              endError = err;
            });
          }
          const [err] = await error;
          assert.match(err.message, /invalid header/);
          assert.strictEqual(endError, err);
          assert.strictEqual(gotEnd, false);
        });
      });

      test('valid header with no blocks ends cleanly', async () => {
        const vals = [];
        const decoder = new BlockDecoder().on('data', (val) => {
          vals.push(val);
        });
        const ended = once(decoder, 'end');
        decoder.end(headerBuf);
        await ended;
        assert.deepEqual(vals, []);
      });

      test('destroy before header completes does not emit invalid header', async () => {
        const decoder = new BlockDecoder();
        const errors = [];
        decoder.on('error', (err) => {
          errors.push(err);
        });
        const closed = once(decoder, 'close');
        decoder.write(headerBuf.subarray(0, 3));
        decoder.destroy();
        await closed;
        assert.deepEqual(errors, []);
      });

      test('invalid sync marker', async () => {
        let decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        let header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"int"'),
            'avro.codec': Buffer.from('null'),
          },
          SYNC
        );
        decoder.write(header.toBuffer());
        decoder.write(Buffer.from([0, 0])); // Empty block.
        decoder.end(Buffer.from('alongerstringthansixteenbytes'));
        await error;
      });

      test('missing codec', async () => {
        let decoder = new BlockDecoder().on('data', () => {});
        const ended = once(decoder, 'end');
        let header = new Header(
          MAGIC_BYTES,
          {'avro.schema': Buffer.from('"int"')},
          SYNC
        );
        decoder.end(header.toBuffer());
        await ended;
      });

      test('unknown codec', async () => {
        let decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        let header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"int"'),
            'avro.codec': Buffer.from('"foo"'),
          },
          SYNC
        );
        decoder.end(header.toBuffer());
        await error;
      });

      test('invalid schema', async () => {
        let decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        let header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"int2"'),
            'avro.codec': Buffer.from('null'),
          },
          SYNC
        );
        decoder.end(header.toBuffer());
        await error;
      });

      test('short header', async () => {
        let vals = [];
        let decoder = new BlockDecoder().on('data', (val) => {
          vals.push(val);
        });
        const ended = once(decoder, 'end');
        let buf = new Header(
          MAGIC_BYTES,
          {'avro.schema': Buffer.from('"int"')},
          SYNC
        ).toBuffer();
        decoder.write(buf.subarray(0, 5)); // Part of header.
        decoder.write(buf.subarray(5));
        decoder.write(Buffer.from([2, 2, 4]));
        decoder.write(SYNC);
        decoder.end();
        await ended;
        assert.deepEqual(vals, [2]);
      });

      test('corrupt data', async () => {
        let type = Type.forSchema('string');
        let decoder = new BlockDecoder().on('data', () => {});
        const error = once(decoder, 'error');
        let header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': Buffer.from('"string"'),
            'avro.codec': Buffer.from('null'),
          },
          SYNC
        );
        decoder.write(header.toBuffer());
        decoder.end(
          new Block(
            5,
            Buffer.concat([
              type.toBuffer('hi'),
              Buffer.from([77]), // Corrupt (negative length).
            ]),
            SYNC
          ).toBuffer()
        );
        await error;
      });
    });
  });

  suite('encode & decode', () => {
    test('uncompressed int', async () => {
      let t = Type.forSchema('int');
      let objs = [];
      let encoderInfos = [];
      let decoderInfos = [];
      let encoder = new streams.BlockEncoder(t).on('block', (info) => {
        encoderInfos.push(info);
      });
      let decoder = new streams.BlockDecoder()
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
      assert.deepEqual(objs, [12, 23, 48]);
      let infos = [{valueCount: 3, rawDataLength: 3, compressedDataLength: 3}];
      assert.deepEqual(encoderInfos, infos);
      assert.deepEqual(decoderInfos, infos);
    });

    test('uncompressed int non decoded', async () => {
      let t = Type.forSchema('int');
      let objs = [];
      let encoder = new streams.BlockEncoder(t);
      let decoder = new streams.BlockDecoder({noDecode: true}).on(
        'data',
        (obj) => {
          objs.push(obj);
        }
      );
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.end(48);
      await ended;
      assert.deepEqual(objs, [Buffer.from([96])]);
    });

    test('uncompressed int after delay', async () => {
      let t = Type.forSchema('int');
      let objs = [];
      let encoder = new streams.BlockEncoder(t);
      let decoder = new streams.BlockDecoder();
      encoder.pipe(decoder);
      encoder.write(12);
      encoder.write(23);
      encoder.end(48);

      await delay(100);
      decoder.on('data', (obj) => {
        objs.push(obj);
      });
      await once(decoder, 'end');
      assert.deepEqual(objs, [12, 23, 48]);
    });

    test('uncompressed empty record', async () => {
      let t = Type.forSchema({type: 'record', name: 'A', fields: []});
      let objs = [];
      let encoder = new streams.BlockEncoder(t);
      let decoder = new streams.BlockDecoder().on('data', (obj) => {
        objs.push(obj);
      });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write({});
      encoder.end({});
      await ended;
      assert.deepEqual(objs, [{}, {}]);
    });

    test('deflated records', async () => {
      let t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'name', type: 'string'},
          {name: 'age', type: 'int'},
        ],
      });
      let Person = t.getRecordConstructor();
      let p1 = [new Person('Ann', 23), new Person('Bob', 25)];
      let p2 = [];
      let encoder = new streams.BlockEncoder(t, {
        codec: 'deflate',
        codecs: {deflate: zlib.deflateRaw},
      });
      let decoder = new streams.BlockDecoder({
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
      assert.deepEqual(p2, p1);
    });

    test('decompression error', async () => {
      let t = Type.forSchema('int');
      let codecs = {
        null: function (data, cb) {
          cb(new Error('ouch'));
        },
      };
      let encoder = new streams.BlockEncoder(t, {codec: 'null'});
      let decoder = new streams.BlockDecoder({codecs});
      const error = once(decoder, 'error');
      encoder.pipe(decoder);
      encoder.end(1);
      await error;
    });

    test('decompression late read', async () => {
      let chunks = [];
      let encoder = new streams.BlockEncoder(Type.forSchema('int'));
      let decoder = new streams.BlockDecoder();
      encoder.pipe(decoder);
      encoder.end(1);
      decoder.on('data', (chunk) => {
        chunks.push(chunk);
      });
      await once(decoder, 'end');
      assert.deepEqual(chunks, [1]);
    });

    test('parse hook', async () => {
      let t1 = Type.forSchema({type: 'map', values: 'int'});
      let t2 = Type.forSchema({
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
      let Person = t2.getItemsType().getRecordConstructor();
      let persons = [];
      let encoder = new streams.BlockEncoder(t1);
      let decoder = new streams.BlockDecoder({parseHook}).on('data', (val) => {
        persons.push(val);
      });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.write({});
      encoder.write({Ann: 23, Bob: 25});
      encoder.write({Celia: 48});
      encoder.end();

      function parseHook(schema) {
        assert.deepEqual(schema, t1.getSchema());
        return t2;
      }
      await ended;
      assert.deepEqual(persons, [
        [],
        [new Person('Ann', 23), new Person('Bob', 25)],
        [new Person('Celia', 48)],
      ]);
    });

    test('reader type', async () => {
      let t1 = Type.forSchema({
        name: 'Person',
        type: 'record',
        fields: [{name: 'name', type: 'string'}],
      });
      let t2 = Type.forSchema({
        name: 'Person',
        type: 'record',
        fields: [
          {name: 'name', type: 'string'},
          {name: 'fullName', aliases: ['name'], type: ['null', 'string']},
          {name: 'age', type: ['null', 'int'], default: null},
        ],
      });
      let persons = [];
      let encoder = new streams.BlockEncoder(t1);
      let decoder = new streams.BlockDecoder({readerSchema: t2}).on(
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
      assert.deepEqual(persons, [
        {name: 'Ann', fullName: 'Ann', age: null},
        {name: 'Jane', fullName: 'Jane', age: null},
      ]);
    });

    test('ignore serialization error', async () => {
      let data = [];
      let numErrs = 0;
      let encoder = new streams.BlockEncoder('int').on('error', () => {
        numErrs++;
      });
      let decoder = new streams.BlockDecoder().on('data', (val) => {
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
      assert.equal(numErrs, 2);
      assert.deepEqual(data, [1, 2, 3]);
    });

    test('custom type error handler', async () => {
      let okVals = [];
      let badVals = [];
      let encoder = new streams.BlockEncoder('int')
        .removeAllListeners('typeError')
        .on('typeError', (err, val) => {
          badVals.push(val);
        });
      let decoder = new streams.BlockDecoder().on('data', (val) => {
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
      assert.deepEqual(okVals, [1, 2]);
      assert.deepEqual(badVals, ['foo', 5.4]);
    });

    test('metadata', async () => {
      let t = Type.forSchema('string');
      let buf = t.toBuffer('hello');
      let sawBuf = false;
      let objs = [];
      let encoder = new streams.BlockEncoder(t, {metadata: {foo: buf}});
      let decoder = new streams.BlockDecoder()
        .on('metadata', (type, codec, header) => {
          assert.deepEqual(header.meta.foo, buf);
          sawBuf = true;
        })
        .on('data', (obj) => {
          objs.push(obj);
        });
      const ended = once(decoder, 'end');
      encoder.pipe(decoder);
      encoder.end('hi');
      await ended;
      assert.deepEqual(objs, ['hi']);
      assert(sawBuf);
    });

    test('empty block', async () => {
      let t = Type.forSchema('int');
      let vals = [];
      let decoder = new streams.BlockDecoder().on('data', (val) => {
        vals.push(val);
      });
      const ended = once(decoder, 'end');
      decoder.write(
        HEADER_TYPE.toBuffer({
          magic: MAGIC_BYTES,
          meta: {
            'avro.schema': Buffer.from('"int"'),
            'avro.codec': Buffer.from('null'),
          },
          sync: SYNC,
        })
      );
      decoder.write(
        BLOCK_TYPE.toBuffer({
          count: 1,
          data: t.toBuffer(1),
          sync: SYNC,
        })
      );
      decoder.write(
        BLOCK_TYPE.toBuffer({
          count: 0,
          data: Buffer.from([]),
          sync: SYNC,
        })
      );
      decoder.write(
        BLOCK_TYPE.toBuffer({
          count: 1,
          data: t.toBuffer(2),
          sync: SYNC,
        })
      );
      decoder.end();
      await ended;
      assert.deepEqual(vals, [1, 2]);
    });
  });
});
