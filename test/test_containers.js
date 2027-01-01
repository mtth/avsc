/* jshint node: true, mocha: true */

'use strict';

var containers = require('../lib/containers'),
    types = require('../lib/types'),
    utils = require('../lib/utils'),
    assert = require('assert'),
    buffer = require('buffer'),
    stream = require('stream');


var Buffer = buffer.Buffer;
var BLOCK_TYPE = containers.BLOCK_TYPE;
var Block = BLOCK_TYPE.recordConstructor;
var HEADER_TYPE = containers.HEADER_TYPE;
var Header = HEADER_TYPE.recordConstructor;
var MAGIC_BYTES = containers.MAGIC_BYTES;
var SYNC = utils.bufferFrom('atokensyncheader');
var Type = types.Type;
var streams = containers.streams;
var builtins = types.builtins;


suite('containers', function () {

  suite('streams', function () {

    function checkFailedWrite(decoder, chunk, pattern, cb) {
      var errors = [];
      var writes = [];
      var endError;
      decoder.on('error', function (err) { errors.push(err); })
        .on('close', function () {
          assert.strictEqual(errors.length, 1);
          assert(pattern.test(errors[0].message));
          assert.strictEqual(writes.length, 1);
          assert.strictEqual(writes[0], errors[0]);
          assert.strictEqual(endError, errors[0]);
          cb();
        });
      decoder.write(chunk, function (err) { writes.push(err); });
      decoder.end(function (err) { endError = err; });
      decoder.resume();
    }

    suite('RawEncoder', function () {

      var RawEncoder = streams.RawEncoder;

      test('flush once', function (cb) {
        var t = Type.forSchema('int');
        var buf;
        var encoder = new RawEncoder(t)
          .on('data', function (chunk) {
            assert.strictEqual(buf, undefined);
            buf = chunk;
          })
          .on('end', function () {
            assert.deepEqual(buf, utils.bufferFrom([2, 0, 3]));
            cb();
          });
        encoder.write(1);
        encoder.write(0);
        encoder.end(-2);
      });

      test('write multiple', function (cb) {
        var t = Type.forSchema('int');
        var bufs = [];
        var encoder = new RawEncoder(t, {batchSize: 1})
          .on('data', function (chunk) {
            bufs.push(chunk);
          })
          .on('end', function () {
            assert.deepEqual(bufs, [utils.bufferFrom([1]), utils.bufferFrom([2])]);
            cb();
          });
        encoder.write(-1);
        encoder.end(1);
      });

      test('resize', function (cb) {
        var t = Type.forSchema({type: 'fixed', name: 'A', size: 2});
        var data = utils.bufferFrom([48, 18]);
        var buf;
        var encoder = new RawEncoder(t, {batchSize: 1})
          .on('data', function (chunk) {
            assert.strictEqual(buf, undefined);
            buf = chunk;
          })
          .on('end', function () {
            assert.deepEqual(buf, data);
            cb();
          });
        encoder.write(data);
        encoder.end();
      });

      test('flush when full', function (cb) {
        var t = Type.forSchema({type: 'fixed', name: 'A', size: 2});
        var data = utils.bufferFrom([48, 18]);
        var chunks = [];
        var encoder = new RawEncoder(t, {batchSize: 2})
          .on('data', function (chunk) { chunks.push(chunk); })
          .on('end', function () {
            assert.deepEqual(chunks, [data, data]);
            cb();
          });
        encoder.write(data);
        encoder.write(data);
        encoder.end();
      });

      test('empty', function (cb) {
        var t = Type.forSchema('int');
        var chunks = [];
        var encoder = new RawEncoder(t, {batchSize: 2})
          .on('data', function (chunk) { chunks.push(chunk); })
          .on('end', function () {
            assert.deepEqual(chunks, []);
            cb();
          });
        encoder.end();
      });

      test('missing writer type', function () {
        assert.throws(function () { new RawEncoder(); });
      });

      test('writer type from schema', function () {
        var encoder = new RawEncoder('int');
        assert(encoder._type instanceof builtins.IntType);
      });

      test('invalid object', function (cb) {
        var t = Type.forSchema('int');
        var encoder = new RawEncoder(t)
          .on('error', function () { cb(); });
        encoder.write('hi');
      });

    });

    suite('collection limits', function () {
      var defaultLimit = new utils.Tap(utils.newBuffer(0)).remainingItems;
      var schema = {type: 'array', items: 'int'};

      setup(function () { Type.__setMaxCollectionItems(2); });
      teardown(function () { Type.__setMaxCollectionItems(defaultLimit); });

      test('raw decoder retries and subsequent values', function (cb) {
        var values = [];
        var decoder = new streams.RawDecoder(schema)
          .on('data', function (val) { values.push(val); })
          .on('end', function () {
            assert.deepEqual(values, [[1, 2], [3, 4]]);
            cb();
          });
        decoder.write(utils.bufferFrom([4, 2]));
        decoder.end(utils.bufferFrom([4, 0, 4, 6, 8, 0]));
      });

      test('raw decoder limit error', function (cb) {
        var decoder = new streams.RawDecoder(schema)
          .on('error', function (err) {
            assert(/collection item limit exceeded/.test(err.message));
            cb();
          });
        decoder.resume();
        decoder.end(utils.bufferFrom([6]));
      });

      test('container header limit error', function (cb) {
        Type.__setMaxCollectionItems(0);
        var decoder = new streams.BlockDecoder()
          .on('error', function (err) {
            assert(/collection item limit exceeded/.test(err.message));
            cb();
          });
        decoder.end(new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom('"int"')
        }, SYNC).toBuffer());
      });

      test('raw noDecode retries and resets the limit', function (cb) {
        var buf = utils.bufferFrom([3, 4, 2, 4, 0]);
        var values = [];
        var decoder = new streams.RawDecoder(schema, {noDecode: true})
          .on('data', function (val) { values.push(val); })
          .on('end', function () {
            assert.deepEqual(values, [buf, buf]);
            cb();
          });
        decoder.write(buf.slice(0, 3));
        decoder.end(Buffer.concat([buf.slice(3), buf]));
      });

      test('raw noDecode limit error', function (cb) {
        var decoder = new streams.RawDecoder(schema, {noDecode: true})
          .on('error', function (err) {
            assert(/collection item limit exceeded/.test(err.message));
            cb();
          });
        decoder.resume();
        decoder.end(utils.bufferFrom([6]));
      });

      test('block noDecode preserves map bytes', function (cb) {
        var t = Type.forSchema({type: 'map', values: 'int'});
        var encoder = new streams.BlockEncoder(t);
        var values = [];
        encoder.pipe(new streams.BlockDecoder({noDecode: true}))
          .on('data', function (val) { values.push(val); })
          .on('end', function () {
            assert.deepEqual(values, [t.toBuffer({a: 1})]);
            cb();
          });
        encoder.end({a: 1});
      });

      test('block noDecode reports invalid sizes', function (cb) {
        var decoder = new streams.BlockDecoder({noDecode: true})
          .on('error', function (err) {
            assert(/invalid collection block size/.test(err.message));
            cb();
          });
        decoder.resume();
        decoder.write(new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom(JSON.stringify(schema))
        }, SYNC).toBuffer());
        decoder.end(new Block(1, utils.bufferFrom([1, 1]), SYNC).toBuffer());
      });

      test('collection limit error fails the pending block write', function (cb) {
        var header = new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom(JSON.stringify(schema))
        }, SYNC);
        var t = Type.forSchema(schema);
        var chunk = Buffer.concat([
          header.toBuffer(),
          new Block(1, t.toBuffer([1, 2, 3]), SYNC).toBuffer(),
          new Block(1, t.toBuffer([4]), SYNC).toBuffer()
        ]);
        checkFailedWrite(new streams.BlockDecoder(), chunk,
          /collection item limit exceeded/, cb);
      });

      test('resolved records in the same block', function (cb) {
        var values = [];
        var encoder = new streams.BlockEncoder(schema);
        var decoder = new streams.BlockDecoder({
          readerSchema: {type: 'array', items: 'long'}
        });
        encoder.pipe(decoder)
          .on('data', function (val) { values.push(val); })
          .on('end', function () {
            assert.deepEqual(values, [[1, 2], [3, 4]]);
            cb();
          });
        encoder.write([1, 2]);
        encoder.end([3, 4]);
      });
    });

    suite('RawDecoder', function () {

      var RawDecoder = streams.RawDecoder;

      test('single item', function (cb) {
        var t = Type.forSchema('int');
        var objs = [];
        var decoder = new RawDecoder(t)
          .on('data', function (obj) { objs.push(obj); })
          .on('end', function () {
            assert.deepEqual(objs, [0]);
            cb();
          });
        decoder.end(utils.bufferFrom([0]));
      });

      test('no writer type', function () {
        assert.throws(function () { new RawDecoder(); });
      });

      test('decoding', function (cb) {
        var t = Type.forSchema('int');
        var objs = [];
        var decoder = new RawDecoder(t)
          .on('data', function (obj) { objs.push(obj); })
          .on('end', function () {
            assert.deepEqual(objs, [1, 2]);
            cb();
          });
        decoder.write(utils.bufferFrom([2]));
        decoder.end(utils.bufferFrom([4]));
      });

      test('no decoding', function (cb) {
        var t = Type.forSchema('int');
        var bufs = [utils.bufferFrom([3]), utils.bufferFrom([124])];
        var objs = [];
        var decoder = new RawDecoder(t, {noDecode: true})
          .on('data', function (obj) { objs.push(obj); })
          .on('end', function () {
            assert.deepEqual(objs, bufs);
            cb();
          });
        decoder.write(bufs[0]);
        decoder.end(bufs[1]);
      });

      test('write partial', function (cb) {
        var t = Type.forSchema('bytes');
        var objs = [];
        var decoder = new RawDecoder(t)
          .on('data', function (obj) { objs.push(obj); })
          .on('end', function () {
            assert.deepEqual(objs, [utils.bufferFrom([6])]);
            cb();
          });
        decoder.write(utils.bufferFrom([2]));
        // Let the first read go through (and return null).
        process.nextTick(function () { decoder.end(utils.bufferFrom([6])); });
      });

      test('read before write', function (cb) {
        var t = Type.forSchema('int');
        var objs = [];
        var decoder = new RawDecoder(t)
          .on('data', function (obj) { objs.push(obj); })
          .on('end', function () {
            assert.deepEqual(objs, [1]);
            cb();
          });
        setTimeout(function () {
          decoder.end(utils.bufferFrom([2]));
        }, 50);
      });

    });

    suite('BlockEncoder', function () {

      var BlockEncoder = streams.BlockEncoder;

      test('invalid type', function () {
        assert.throws(function () { new BlockEncoder(); });
      });

      test('invalid codec', function () {
        var t = Type.forSchema('int');
        assert.throws(function () { new BlockEncoder(t, {codec: 'foo'}); });
      });

      test('invalid metadata', function () {
        var t = Type.forSchema('int');
        assert.throws(function () {
          new BlockEncoder(t, {metadata: {bar: 'foo'}});
        }, /invalid metadata/);
      });

      test('invalid object', function (cb) {
        var t = Type.forSchema('int');
        var encoder = new BlockEncoder(t)
          .on('error', function () { cb(); });
        encoder.write('hi');
      });

      test('empty eager header', function (cb) {
        var t = Type.forSchema('int');
        var chunks = [];
        var encoder = new BlockEncoder(t, {writeHeader: true})
          .on('data', function (chunk) { chunks.push(chunk); })
          .on('end', function () {
            assert.equal(chunks.length, 1);
            cb();
          });
        encoder.end();
      });

      test('empty lazy header', function (cb) {
        var t = Type.forSchema('int');
        var pushed = false;
        var encoder = new BlockEncoder(t, {omitHeader: false})
          .on('data', function () { pushed = true; })
          .on('end', function () {
            assert(!pushed);
            cb();
          });
        encoder.end();
      });

      test('empty pipe', function (cb) {
        var t = Type.forSchema('int');
        var rs = new stream.Readable();
        rs._read = function () { this.push(null); };
        var ws = new stream.Writable().on('finish', function () { cb(); });
        rs.pipe(new BlockEncoder(t)).pipe(ws);
      });

      test('flush on finish', function (cb) {
        var t = Type.forSchema('int');
        var chunks = [];
        var encoder = new BlockEncoder(t, {
          omitHeader: true,
          syncMarker: SYNC
        }).on('data', function (chunk) { chunks.push(chunk); })
          .on('end', function () {
            assert.deepEqual(chunks, [
              utils.bufferFrom([6]),
              utils.bufferFrom([6]),
              utils.bufferFrom([24, 0, 8]),
              SYNC
            ]);
            cb();
          });
        encoder.write(12);
        encoder.write(0);
        encoder.end(4);
      });

      test('flush on finish slow codec', function (cb) {
        var t = Type.forSchema('int');
        var pushed = false;
        var encoder = new BlockEncoder(t, {
          blockSize: 1,
          codec: 'slow',
          codecs: {slow: slowCodec},
          writeHeader: false
        }).on('data', function () { pushed = true; })
          .on('end', function () {
            assert(pushed);
            cb();
          });
        encoder.write(12);
        encoder.end();

        function slowCodec(buf, cb) {
          setTimeout(function () { cb(null, buf); }, 50);
        }
      });

      test('flush when full', function (cb) {
        var chunks = [];
        var encoder = new BlockEncoder(Type.forSchema('int'), {
          writeHeader: false,
          syncMarker: SYNC,
          blockSize: 2
        }).on('data', function (chunk) { chunks.push(chunk); })
          .on('end', function () {
            assert.deepEqual(
              chunks,
              [
                utils.bufferFrom([2]), utils.bufferFrom([2]), utils.bufferFrom([2]), SYNC,
                utils.bufferFrom([2]), utils.bufferFrom([4]), utils.bufferFrom([128, 1]), SYNC
              ]
            );
            cb();
          });
        encoder.write(1);
        encoder.end(64);
      });

      test('resize', function (cb) {
        var t = Type.forSchema({type: 'fixed', size: 8, name: 'Eight'});
        var buf = utils.bufferFrom('abcdefgh');
        var chunks = [];
        var encoder = new BlockEncoder(t, {
          omitHeader: true,
          syncMarker: SYNC,
          blockSize: 4
        }).on('data', function (chunk) { chunks.push(chunk); })
          .on('end', function () {
            var b1 = utils.bufferFrom([4]);
            var b2 = utils.bufferFrom([32]);
            assert.deepEqual(chunks, [b1, b2, Buffer.concat([buf, buf]), SYNC]);
            cb();
          });
        encoder.write(buf);
        encoder.end(buf);
      });

      test('compression error', function (cb) {
        var t = Type.forSchema('int');
        var codecs = {
          invalid: function (data, cb) { cb(new Error('ouch')); }
        };
        var encoder = new BlockEncoder(t, {codec: 'invalid', codecs: codecs})
          .on('error', function () { cb(); });
        encoder.end(12);
      });

      test('write non-canonical schema', function (cb) {
        var obj = {type: 'fixed', size: 2, name: 'Id', doc: 'An id.'};
        var id = utils.bufferFrom([1, 2]);
        var ids = [];
        var encoder = new BlockEncoder(obj);
        var decoder = new streams.BlockDecoder()
          .on('metadata', function (type, codec, header) {
            var schema = JSON.parse(header.meta['avro.schema'].toString());
            assert.deepEqual(schema, obj); // Check that doc field not stripped.
          })
          .on('data', function (id) { ids.push(id); })
          .on('end', function () {
            assert.deepEqual(ids, [id]);
            cb();
          });
        encoder.pipe(decoder);
        encoder.end(id);
      });

    });

    suite('BlockDecoder', function () {

      var BlockDecoder = streams.BlockDecoder;

      var emptySchema = {type: 'record', name: 'Empty', fields: []};
      var headerBuf = new Header(MAGIC_BYTES, {
        'avro.schema': utils.bufferFrom(JSON.stringify(emptySchema))
      }, SYNC).toBuffer();

      function emptyBlock(count) {
        return new Block(count, utils.newBuffer(0), SYNC).toBuffer();
      }

      [-1, 10000001, 2147483648, 4294967297].forEach(function (count) {
        test('invalid block count ' + count, function (cb) {
          var decoder = new BlockDecoder({
            codecs: {'null': function () { assert.fail('unexpected block'); }}
          }).on('error', function (err) {
            assert(/invalid block count/.test(err.message));
            cb();
          });
          decoder.end(Buffer.concat([headerBuf, emptyBlock(count)]));
        });
      });

      test('destroy from metadata settles the header write', function (cb) {
        var errors = [];
        var decoder = new BlockDecoder({
          codecs: {'null': function () { assert.fail('unexpected decompression'); }}
        });
        decoder.once('metadata', function () { decoder.destroy(); });
        decoder.once('close', function () {
          // The write callback can run after close.
          setImmediate(function () {
            assert.strictEqual(errors.length, 1);
            assert(/destroyed/.test(errors[0].message));
            assert.strictEqual(decoder.writableLength, 0);
            cb();
          });
        });
        decoder.read(0);
        decoder.write(Buffer.concat([headerBuf, emptyBlock(1)]), function (err) {
          errors.push(err);
        });
      });

      test('destroy from block settles the write once', function (cb) {
        var errors = [];
        var decoder = new BlockDecoder({
          codecs: {'null': function (data, done) { setImmediate(done, null, data); }}
        });
        decoder.once('block', function () { decoder.destroy(); });
        decoder.once('close', function () {
          assert.strictEqual(errors.length, 1);
          assert(/destroyed/.test(errors[0].message));
          cb();
        });
        decoder.read(0);
        // Node can suppress duplicate callbacks after destroy.
        var chunk = Buffer.concat([headerBuf, emptyBlock(0)]);
        decoder._write(chunk, 'buffer', function (err) { errors.push(err); });
      });

      test('decompression failure fails the write', function (cb) {
        var cause = new Error('bad data');
        var decoder = new BlockDecoder({
          codecs: {'null': function (data, done) { done(cause); }}
        });
        decoder.once('error', function (err) {
          assert.strictEqual(err.cause, cause);
        });
        var chunk = Buffer.concat([headerBuf, emptyBlock(1)]);
        checkFailedWrite(decoder, chunk, /null codec decompression error/, cb);
      });

      test('decompression failure with a later block queued', function (cb) {
        var first = true;
        var decoder = new BlockDecoder({
          codecs: {'null': function (data, done) {
            if (first) {
              first = false;
              setImmediate(done, new Error('bad data'));
            } else {
              done(null, data);
            }
          }}
        });
        decoder.on('data', function () { assert.fail('unexpected record'); });
        var chunk = Buffer.concat([headerBuf, emptyBlock(1), emptyBlock(1)]);
        checkFailedWrite(decoder, chunk, /null codec decompression error/, cb);
      });

      ['success', 'failure'].forEach(function (result) {
        test('ignore late codec ' + result + ' after a failed write', function (cb) {
          var decoder = new BlockDecoder({
            codecs: {'null': function (data, done) {
              var err = result === 'failure' ? new Error('late error') : null;
              process.nextTick(done, err, data);
            }}
          });
          decoder.on('block', function () { assert.fail('unexpected block'); });
          // The second block's negative count fails the write before the
          // first block's codec callback runs, but destruction can happen later.
          var chunk = Buffer.concat([headerBuf, emptyBlock(1), utils.bufferFrom([1])]);
          checkFailedWrite(decoder, chunk, /invalid block count/, cb);
        });
      });

      test('destroy settles a write during decompression', function (cb) {
        var pending = [];
        var errors = [];
        var decoder = new BlockDecoder({
          codecs: {'null': function (data, done) { pending.push(done); }}
        }).on('block', function () {
          assert.fail('unexpected block');
        }).on('close', function () {
          assert.strictEqual(pending.length, 2);
          pending[0](null, utils.newBuffer(0));
          pending[1](new Error('late codec error'));
          assert.strictEqual(errors.length, 1);
          assert(/destroyed/.test(errors[0].message));
          assert.strictEqual(decoder.writableLength, 0);
          cb();
        });
        var chunk = Buffer.concat([headerBuf, emptyBlock(1), emptyBlock(1)]);
        decoder.write(chunk, function (err) { errors.push(err); });
        decoder.destroy();
      });

      test('negative block length fails the write', function (cb) {
        var decoder = new BlockDecoder();
        decoder.write(headerBuf);
        decoder.write(utils.bufferFrom([2])); // One record.
        checkFailedWrite(decoder, utils.bufferFrom([1]), /invalid block length/, cb);
      });

      test('split block length', function (cb) {
        var data = utils.newBuffer(64);
        data.fill(42);
        var header = new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom('{"type":"fixed","name":"F","size":64}')
        }, SYNC);
        var block = new Block(1, data, SYNC).toBuffer();
        var values = [];
        var decoder = new BlockDecoder()
          .on('data', function (val) { values.push(val); })
          .on('end', function () {
            assert.deepEqual(values, [data]);
            cb();
          });
        decoder.write(header.toBuffer());
        decoder.write(block.slice(0, 2));
        decoder.end(block.slice(2));
      });

      suite('null records', function () {
        var header = new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom('["null","int"]')
        }, SYNC);
        var block = new Block(2, utils.bufferFrom([0, 2, 42]), SYNC);
        var chunk = Buffer.concat([header.toBuffer(), block.toBuffer()]);

        test('reject a top-level null before another record', function (cb) {
          checkFailedWrite(new BlockDecoder(), chunk, /top-level null/, cb);
        });

        test('reject a single null record', function (cb) {
          var header = new Header(MAGIC_BYTES, {
            'avro.schema': utils.bufferFrom('"null"')
          }, SYNC);
          checkFailedWrite(new BlockDecoder(),
            Buffer.concat([header.toBuffer(), emptyBlock(1)]), /top-level null/, cb);
        });

        test('preserve encoded nulls with noDecode', function (cb) {
          var values = [];
          new BlockDecoder({noDecode: true})
            .on('data', function (buf) { values.push(buf); })
            .on('end', function () {
              assert.deepEqual(Buffer.concat(values), block.data);
              cb();
            })
            .end(chunk);
        });

        test('allow nested nulls', function (cb) {
          var header = new Header(MAGIC_BYTES, {
            'avro.schema': utils.bufferFrom('{"type":"array","items":"null"}')
          }, SYNC);
          var block = new Block(1, utils.bufferFrom([2, 0]), SYNC);
          var values = [];
          new BlockDecoder()
            .on('data', function (val) { values.push(val); })
            .on('end', function () {
              assert.deepEqual(values, [[null]]);
              cb();
            })
            .end(Buffer.concat([header.toBuffer(), block.toBuffer()]));
        });
      });

      test('truncated block fails the pending write', function (cb) {
        var header = new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom('"int"')
        }, SYNC);
        var chunk = Buffer.concat([header.toBuffer(), emptyBlock(1), emptyBlock(1)]);
        checkFailedWrite(new BlockDecoder(), chunk, /truncated block/, cb);
      });

      [false, true].forEach(function (asyncCodec) {
        var title = 'truncated final record with ' + (asyncCodec ? 'async' : 'sync') +
          ' decompression';
        test(title, function (cb) {
          var header = new Header(MAGIC_BYTES, {
            'avro.schema': utils.bufferFrom('"int"')
          }, SYNC);
          var block = new Block(2, utils.bufferFrom([2]), SYNC);
          var decoder = new BlockDecoder(asyncCodec ? {
            codecs: {'null': function (data, done) { setImmediate(done, null, data); }}
          } : {});
          decoder.on('finish', function () { assert.fail('unexpected finish'); });
          checkFailedWrite(decoder, Buffer.concat([header.toBuffer(), block.toBuffer()]),
            /truncated block/, cb);
        });
      });

      test('malformed block length reports a stream error', function (cb) {
        var decoder = new BlockDecoder().on('error', function (err) {
          assert(/invalid long encoding/.test(err.message));
          cb();
        });
        var length = utils.newBuffer(10);
        length.fill(0x80);
        decoder.write(headerBuf);
        decoder.write(Buffer.concat([utils.bufferFrom([2]), length.slice(0, 9)]));
        decoder.end(length.slice(9));
      });

      [false, true].forEach(function (asyncCodec) {
        var title = 'drain zero-byte records in noDecode mode with ' +
          (asyncCodec ? 'async' : 'sync') + ' decompression';
        test(title, function (cb) {
          var opts = {noDecode: true};
          if (asyncCodec) {
            opts.codecs = {'null': function (data, done) {
              setImmediate(done, null, data);
            }};
          }
          var writes = 0;
          var decoder = new BlockDecoder(opts)
            .on('data', function () { assert.fail('unexpected bytes'); })
            .on('end', function () {
              assert.strictEqual(writes, 1);
              cb();
            });
          decoder.write(Buffer.concat([headerBuf, emptyBlock(10), emptyBlock(2)]),
            function (err) {
              assert.ifError(err);
              writes++;
            });
          decoder.end(emptyBlock(1));
        });
      });

      test('reject a truncated record in noDecode mode', function (cb) {
        var header = new Header(MAGIC_BYTES, {
          'avro.schema': utils.bufferFrom('"int"')
        }, SYNC);
        checkFailedWrite(new BlockDecoder({noDecode: true}),
          Buffer.concat([header.toBuffer(), emptyBlock(1)]), /truncated block/, cb);
      });

      test('split count and queued empty blocks', function (cb) {
        var n = 0;
        var decoder = new BlockDecoder()
          .on('data', function (val) {
            assert.deepEqual(val, {});
            assert(++n <= 66);
          })
          .on('end', function () {
            assert.strictEqual(n, 66);
            cb();
          });
        var block = emptyBlock(64);
        decoder.write(Buffer.concat([headerBuf, block.slice(0, 1)]));
        decoder.end(Buffer.concat([
          block.slice(1), emptyBlock(0), emptyBlock(2), emptyBlock(0)
        ]));
      });

      suite('block count limits', function () {
        var defaultLimit = new BlockDecoder()._maxBlockCount;

        teardown(function () { streams.__setMaxBlockCount(defaultLimit); });

        test('invalid limits', function () {
          [-1, 0, 1.5, NaN, Infinity, 4503599627370496, '1'].forEach(function (n) {
            assert.throws(function () { streams.__setMaxBlockCount(n); });
          });
          assert.strictEqual(new BlockDecoder()._maxBlockCount, defaultLimit);
        });

        test('reject counts above the configured limit', function (cb) {
          streams.__setMaxBlockCount(2);
          var decoder = new BlockDecoder().on('error', function (err) {
            assert(/invalid block count/.test(err.message));
            cb();
          });
          streams.__setMaxBlockCount(3);
          decoder.end(Buffer.concat([headerBuf, emptyBlock(3)]));
        });

        test('reject negative counts at the maximum limit', function (cb) {
          streams.__setMaxBlockCount(4503599627370495);
          var block = emptyBlock(4503599627370496);
          block[0] |= 1; // Set the sign bit before rounding can discard it.
          var decoder = new BlockDecoder().on('error', function (err) {
            assert(/invalid block count/.test(err.message));
            cb();
          });
          decoder.end(Buffer.concat([headerBuf, block]));
        });

        test('split zero-byte records at the configured limit', function (cb) {
          streams.__setMaxBlockCount(2);
          var counts = [];
          var n = 0;
          var encoder = new streams.BlockEncoder(emptySchema);
          encoder.pipe(new BlockDecoder())
            .on('block', function (info) { counts.push(info.valueCount); })
            .on('data', function () { assert(++n <= 3); })
            .on('end', function () {
              assert.deepEqual(counts, [2, 1]);
              assert.strictEqual(n, 3);
              cb();
            });
          streams.__setMaxBlockCount(1);
          encoder.write({});
          encoder.write({});
          encoder.end({});
        });
      });

      test('malformed header fails the write without retrying', function (cb) {
        var invalid = utils.newBuffer(10);
        invalid.fill(0x80);
        var decoder = new BlockDecoder();
        var writeError;
        decoder.on('error', function (err) {
          assert(/invalid long encoding/.test(err.message));
          assert.strictEqual(err, writeError);
          cb();
        });
        decoder.write(Buffer.concat([MAGIC_BYTES, invalid]), function (err) {
          writeError = err;
        });
        decoder.end(headerBuf);
      });

      test('empty default encoder output round-trips', function (cb) {
        var encoder = new streams.BlockEncoder('int');
        encoder.pipe(new BlockDecoder())
          .on('data', function () { assert.fail('unexpected record'); })
          .on('end', cb);
        encoder.end();
      });

      function checkFailedEnd(chunk, pattern, cb) {
        var endError;
        var decoder = new BlockDecoder().on('error', function (err) {
          assert(pattern.test(err.message));
          assert(!decoder.writableFinished);
          assert.strictEqual(err, endError);
          cb();
        });
        decoder.on('finish', function () { assert.fail('unexpected finish'); });
        decoder.resume();
        decoder.write(chunk);
        decoder.end(function (err) { endError = err; });
      }

      [3, MAGIC_BYTES.length, headerBuf.length - 1].forEach(function (length) {
        test('incomplete header at EOF after ' + length + ' bytes', function (cb) {
          checkFailedEnd(headerBuf.slice(0, length), /invalid header/, cb);
        });
      });

      ['count', 'length', 'data', 'sync marker'].forEach(function (part, i) {
        test('incomplete block ' + part + ' at EOF', function (cb) {
          var header = new Header(MAGIC_BYTES, {
            'avro.schema': utils.bufferFrom('"int"')
          }, SYNC);
          // Both the count and byte length take two bytes.
          var data = utils.newBuffer(64);
          data.fill(0);
          var block = new Block(64, data, SYNC).toBuffer();
          var partial = block.slice(0, [1, 3, 5, -1][i]);
          checkFailedEnd(Buffer.concat([header.toBuffer(), block, partial]),
            /truncated block/, cb);
        });
      });

      test('complete header without blocks', function (cb) {
        var decoder = new BlockDecoder()
          .on('data', function () { assert.fail('unexpected record'); })
          .on('end', cb);
        decoder.write(headerBuf.slice(0, -1));
        decoder.end(headerBuf.slice(-1));
      });

      test('destroy during header decoding', function (cb) {
        var decoder = new BlockDecoder().on('close', cb);
        decoder.write(MAGIC_BYTES);
        decoder.destroy();
      });

      test('invalid magic bytes', function (cb) {
        var decoder = new BlockDecoder()
          .on('data', function () {})
          .on('error', function () { cb(); });
        decoder.write(utils.bufferFrom([0, 3, 2]));
        decoder.write(utils.bufferFrom([1]));
      });

      test('invalid sync marker', function (cb) {
        var decoder = new BlockDecoder();
        decoder.write(headerBuf);
        decoder.write(utils.bufferFrom([0, 0])); // Empty block.
        checkFailedWrite(decoder, utils.bufferFrom('invalidsyncbytes'),
          /invalid sync marker/, cb);
      });

      test('missing codec', function (cb) {
        var decoder = new BlockDecoder()
          .on('data', function () {})
          .on('end', function () { cb(); });
        var header = new Header(
          MAGIC_BYTES,
          {'avro.schema': utils.bufferFrom('"int"')},
          SYNC
        );
        decoder.end(header.toBuffer());
      });

      test('unknown codec', function (cb) {
        var decoder = new BlockDecoder()
          .on('data', function () {})
          .on('error', function () { cb(); });
        var header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': utils.bufferFrom('"int"'),
            'avro.codec': utils.bufferFrom('"foo"')
          },
          SYNC
        );
        decoder.end(header.toBuffer());
      });

      test('invalid schema', function (cb) {
        var decoder = new BlockDecoder()
          .on('data', function () {})
          .on('error', function () { cb(); });
        var header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': utils.bufferFrom('"int2"'),
            'avro.codec': utils.bufferFrom('null')
          },
          SYNC
        );
        decoder.end(header.toBuffer());
      });

      test('short header', function (cb) {
        var vals = [];
        var decoder = new BlockDecoder()
          .on('data', function (val) { vals.push(val); })
          .on('end', function () {
            assert.deepEqual(vals, [2]);
            cb();
          });
        var buf = new Header(
          MAGIC_BYTES,
          {'avro.schema': utils.bufferFrom('"int"')},
          SYNC
        ).toBuffer();
        decoder.write(buf.slice(0, 5)); // Part of header.
        decoder.write(buf.slice(5));
        decoder.write(utils.bufferFrom([2, 2, 4]));
        decoder.write(SYNC);
        decoder.end();
      });

      test('corrupt data', function (cb) {
        var type = Type.forSchema('string');
        var decoder = new BlockDecoder()
          .on('data', function () {})
          .on('error', function () { cb(); });
        var header = new Header(
          MAGIC_BYTES,
          {
            'avro.schema': utils.bufferFrom('"string"'),
            'avro.codec': utils.bufferFrom('null')
          },
          SYNC
        );
        decoder.write(header.toBuffer());
        decoder.end(new Block(
          5,
          Buffer.concat([
            type.toBuffer('hi'),
            utils.bufferFrom([77]) // Corrupt (negative length).
          ]),
          SYNC
        ).toBuffer());
      });

    });

  });

  suite('encode & decode', function () {

    test('uncompressed int', function (cb) {
      var t = Type.forSchema('int');
      var objs = [];
      var encoderInfos = [];
      var decoderInfos = [];
      var encoder = new streams.BlockEncoder(t)
        .on('block', function (info) { encoderInfos.push(info); });
      var decoder = new streams.BlockDecoder()
        .on('block', function (info) { decoderInfos.push(info); })
        .on('data', function (obj) { objs.push(obj); })
        .on('end', function () {
          assert.deepEqual(objs, [12, 23, 48]);
          var infos = [
            {valueCount: 3, rawDataLength: 3, compressedDataLength: 3}
          ];
          assert.deepEqual(encoderInfos, infos);
          assert.deepEqual(decoderInfos, infos);
          cb();
        });
      encoder.pipe(decoder);
      encoder.write(12);
      encoder.write(23);
      encoder.end(48);
    });

    test('uncompressed int non decoded', function (cb) {
      var t = Type.forSchema('int');
      var objs = [];
      var encoder = new streams.BlockEncoder(t);
      var decoder = new streams.BlockDecoder({noDecode: true})
        .on('data', function (obj) { objs.push(obj); })
        .on('end', function () {
          assert.deepEqual(objs, [utils.bufferFrom([96])]);
          cb();
        });
      encoder.pipe(decoder);
      encoder.end(48);
    });

    test('uncompressed int after delay', function (cb) {
      var t = Type.forSchema('int');
      var objs = [];
      var encoder = new streams.BlockEncoder(t);
      var decoder = new streams.BlockDecoder();
      encoder.pipe(decoder);
      encoder.write(12);
      encoder.write(23);
      encoder.end(48);

      setTimeout(function () {
        decoder
          .on('data', function (obj) { objs.push(obj); })
          .on('end', function () {
            assert.deepEqual(objs, [12, 23, 48]);
            cb();
          });
      }, 100);
    });

    test('uncompressed empty record', function (cb) {
      var t = Type.forSchema({type: 'record', name: 'A', fields: []});
      var objs = [];
      var encoder = new streams.BlockEncoder(t);
      var decoder = new streams.BlockDecoder()
        .on('data', function (obj) { objs.push(obj); })
        .on('end', function () {
          assert.deepEqual(objs, [{}, {}]);
          cb();
        });
      encoder.pipe(decoder);
      encoder.write({});
      encoder.end({});
    });

    test('deflated records', function (cb) {
      var t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'name', type: 'string'},
          {name: 'age', type: 'int'}
        ]
      });
      var Person = t.getRecordConstructor();
      var p1 = [
        new Person('Ann', 23),
        new Person('Bob', 25)
      ];
      var p2 = [];
      var encoder = new streams.BlockEncoder(t, {codec: 'deflate'});
      var decoder = new streams.BlockDecoder()
        .on('data', function (obj) { p2.push(obj); })
        .on('end', function () {
          assert.deepEqual(p2, p1);
          cb();
        });
      encoder.pipe(decoder);
      var i, l;
      for (i = 0, l = p1.length; i < l; i++) {
        encoder.write(p1[i]);
      }
      encoder.end();
    });

    test('decompression error', function (cb) {
      var t = Type.forSchema('int');
      var codecs = {
        'null': function (data, cb) { cb(new Error('ouch')); }
      };
      var encoder = new streams.BlockEncoder(t, {codec: 'null'});
      var decoder = new streams.BlockDecoder({codecs: codecs})
        .on('error', function () { cb(); });
      encoder.pipe(decoder);
      encoder.end(1);
    });

    test('decompression late read', function (cb) {
      var chunks = [];
      var encoder = new streams.BlockEncoder(Type.forSchema('int'));
      var decoder = new streams.BlockDecoder();
      encoder.pipe(decoder);
      encoder.end(1);
      decoder.on('data', function (chunk) { chunks.push(chunk); })
        .on('end', function () {
          assert.deepEqual(chunks, [1]);
          cb();
        });
    });

    test('parse hook', function (cb) {
      var t1 = Type.forSchema({type: 'map', values: 'int'});
      var t2 = Type.forSchema({
        type: 'array',
        items: {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'name', type: 'string'},
            {name: 'age', type: 'int'}
          ]
        }
      });
      var Person = t2.getItemsType().getRecordConstructor();
      var persons = [];
      var encoder = new streams.BlockEncoder(t1);
      var decoder = new streams.BlockDecoder({parseHook: parseHook})
        .on('data', function (val) { persons.push(val); })
        .on('end', function () {
          assert.deepEqual(
            persons,
            [
              [],
              [new Person('Ann', 23), new Person('Bob', 25)],
              [new Person('Celia', 48)]
            ]
          );
          cb();
        });
      encoder.pipe(decoder);
      encoder.write({});
      encoder.write({Ann: 23, Bob: 25});
      encoder.write({Celia: 48});
      encoder.end();

      function parseHook(schema) {
        assert.deepEqual(schema, t1.getSchema());
        return t2;
      }
    });

    test('reader type', function (cb) {
      var t1 = Type.forSchema({
        name: 'Person',
        type: 'record',
        fields: [
          {name: 'name', type: 'string'},
        ]
      });
      var t2 = Type.forSchema({
        name: 'Person',
        type: 'record',
        fields: [
          {name: 'name', type: 'string'},
          {name: 'fullName', aliases: ['name'], type: ['null', 'string']},
          {name: 'age', type: ['null', 'int'], 'default': null}
        ]
      });
      var persons = [];
      var encoder = new streams.BlockEncoder(t1);
      var decoder = new streams.BlockDecoder({readerSchema: t2})
        .on('data', function (val) { persons.push(val); })
        .on('end', function () {
          assert.deepEqual(
            persons,
            [
              {name: 'Ann', fullName: 'Ann', age: null},
              {name: 'Jane', fullName: 'Jane', age: null}
            ]
          );
          cb();
        });
      encoder.pipe(decoder);
      encoder.write({name: 'Ann'});
      encoder.write({name: 'Jane'});
      encoder.end();
    });

    test('ignore serialization error', function (cb) {
      var data = [];
      var numErrs = 0;
      var encoder = new streams.BlockEncoder('int')
        .on('error', function () { numErrs++; });
      var decoder = new streams.BlockDecoder()
        .on('data', function (val) { data.push(val); })
        .on('end', function () {
          assert.equal(numErrs, 2);
          assert.deepEqual(data, [1, 2, 3]);
          cb();
        });
      encoder.pipe(decoder);
      encoder.write(1);
      encoder.write('foo');
      encoder.write(2);
      encoder.write(3);
      encoder.write(4.5);
      encoder.end();
    });

    test('custom type error handler', function (cb) {
      var okVals = [];
      var badVals = [];
      var encoder = new streams.BlockEncoder('int')
        .removeAllListeners('typeError')
        .on('typeError', function (err, val) { badVals.push(val); });
      var decoder = new streams.BlockDecoder()
        .on('data', function (val) { okVals.push(val); })
        .on('end', function () {
          assert.deepEqual(okVals, [1, 2]);
          assert.deepEqual(badVals, ['foo', 5.4]);
          cb();
        });
      encoder.pipe(decoder);
      encoder.write('foo');
      encoder.write(1);
      encoder.write(2);
      encoder.write(5.4);
      encoder.end();
    });

    test('metadata', function (cb) {
      var t = Type.forSchema('string');
      var buf = t.toBuffer('hello');
      var sawBuf = false;
      var objs = [];
      var encoder = new streams.BlockEncoder(t, {metadata: {foo: buf}});
      var decoder = new streams.BlockDecoder()
        .on('metadata', function (type, codec, header) {
          assert.deepEqual(header.meta.foo, buf);
          sawBuf = true;
        })
        .on('data', function (obj) { objs.push(obj); })
        .on('end', function () {
          assert.deepEqual(objs, ['hi']);
          assert(sawBuf);
          cb();
        });
      encoder.pipe(decoder);
      encoder.end('hi');
    });

    test('empty block', function (cb) {
      var t = Type.forSchema('int');
      var vals = [];
      var decoder = new streams.BlockDecoder()
        .on('data', function (val) { vals.push(val); })
        .on('end', function () {
          assert.deepEqual(vals, [1, 2]);
          cb();
        });
      decoder.write(HEADER_TYPE.toBuffer({
        magic: MAGIC_BYTES,
        meta: {
          'avro.schema': utils.bufferFrom('"int"'),
          'avro.codec': utils.bufferFrom('null')
        },
        sync: SYNC
      }));
      decoder.write(BLOCK_TYPE.toBuffer({
        count: 1, data: t.toBuffer(1), sync: SYNC
      }));
      decoder.write(BLOCK_TYPE.toBuffer({
        count: 0, data: utils.bufferFrom([]), sync: SYNC
      }));
      decoder.write(BLOCK_TYPE.toBuffer({
        count: 1, data: t.toBuffer(2), sync: SYNC
      }));
      decoder.end();
    });

  });

});
