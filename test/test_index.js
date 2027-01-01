/* jshint node: true, mocha: true */

'use strict';

if (process.browser) {
  return;
}

var index = require('../lib'),
    services = require('../lib/services'),
    types = require('../lib/types'),
    utils = require('../lib/utils'),
    assert = require('assert'),
    buffer = require('buffer'),
    fs = require('fs'),
    os = require('os'),
    path = require('path');

var Buffer = buffer.Buffer;

var DPATH = path.join(__dirname, 'dat');


suite('index', function () {

  suite('parse', function () {

    var parse = index.parse;

    test('type object', function () {
      var obj = {
        type: 'record',
        name: 'Person',
        fields: [{name: 'so', type: 'Person'}]
      };
      assert(parse(obj) instanceof types.builtins.RecordType);
    });

    test('protocol object', function () {
      var obj = {protocol: 'Foo'};
      assert(parse(obj) instanceof services.Service);
    });

    test('type instance', function () {
      var type = parse({
        type: 'record',
        name: 'Person',
        fields: [{name: 'so', type: 'Person'}]
      });
      assert.strictEqual(parse(type), type);
    });

    test('stringified type schema', function () {
      assert(parse('"int"') instanceof types.builtins.IntType);
    });

    test('type name', function () {
      assert(parse('double') instanceof types.builtins.DoubleType);
    });

    test('type schema file', function () {
      var t1 = parse({type: 'fixed', name: 'id.Id', size: 64});
      var t2 = parse(path.join(__dirname, 'dat', 'Id.avsc'));
      assert.deepEqual(JSON.stringify(t1), JSON.stringify(t2));
    });

  });

  test('createFileDecoder', function (cb) {
    var n = 0;
    var type = index.parse(path.join(DPATH, 'Person.avsc'));
    index.createFileDecoder(path.join(DPATH, 'person-10.avro'))
      .on('metadata', function (writerType) {
        assert.equal(writerType.toString(), type.toString());
      })
      .on('data', function (obj) {
        n++;
        assert(type.isValid(obj));
      })
      .on('end', function () {
        assert.equal(n, 10);
        cb();
      });
  });

  test('createFileDecoder rejects a truncated header', function (cb) {
    var dir = fs.mkdtempSync(path.join(os.tmpdir(), 'avsc-'));
    var fpath = path.join(dir, 'truncated.avro');
    fs.writeFileSync(fpath, 'Obj\x01');
    index.createFileDecoder(fpath).on('error', function (err) {
      fs.unlinkSync(fpath);
      fs.rmdirSync(dir);
      assert(/invalid header/.test(err.message));
      cb();
    });
  });

  test('createFileEncoder', function (cb) {
    var type = types.Type.forSchema({
      type: 'record',
      name: 'Person',
      fields: [
        {name: 'name', type: 'string'},
        {name: 'age', type: 'int'}
      ]
    });
    var dir = fs.mkdtempSync(path.join(os.tmpdir(), 'avsc-'));
    var fpath = path.join(dir, 'person.avro');
    var encoder = index.createFileEncoder(fpath, type);
    encoder.write({name: 'Ann', age: 32});
    encoder.end({name: 'Bob', age: 33});
    var n = 0;
    encoder.on('finish', function () {
      setTimeout(function () { // Hack to wait until the file is flushed.
        index.createFileDecoder(fpath)
          .on('data', function (obj) {
            n++;
            assert(type.isValid(obj));
          })
          .on('end', function () {
            fs.unlinkSync(fpath);
            fs.rmdirSync(dir);
            assert.equal(n, 2);
            cb();
          });
      }, 50);
    });
  });

  test('extractFileHeader', function () {
    var header;
    var fpath = path.join(DPATH, 'person-10.avro');
    header = index.extractFileHeader(fpath);
    assert(header !== null);
    assert.equal(typeof header.meta['avro.schema'], 'object');
    header = index.extractFileHeader(fpath, {decode: false});
    assert(Buffer.isBuffer(header.meta['avro.schema']));
    var defaultLimit = new utils.Tap(utils.newBuffer(0)).remainingItems;
    types.Type.__setMaxCollectionItems(Object.keys(header.meta).length);
    try {
      header = index.extractFileHeader(fpath, {size: 2});
      assert.equal(typeof header.meta['avro.schema'], 'object');
    } finally {
      types.Type.__setMaxCollectionItems(defaultLimit);
    }
    header = index.extractFileHeader(path.join(DPATH, 'person-10.avro.raw'));
    assert(header === null);
    header = index.extractFileHeader(
      path.join(DPATH, 'person-10.no-codec.avro')
    );
    assert(header !== null);
  });

});
