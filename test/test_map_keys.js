/* jshint node: true, mocha: true */
'use strict';
var assert = require('assert');
var Type = require('../lib/types').Type;

suite('map own keys', function () {
  function map(value) {
    var result = {constructor: value, toString: value, hasOwnProperty: value, '': value, '\u2603': value};
    Object.defineProperty(result, '__proto__', {
      value: value, enumerable: true, writable: true, configurable: true
    });
    return result;
  }
  function check(actual, expected) {
    assert.strictEqual(Object.getPrototypeOf(actual), Object.prototype);
    assert.deepEqual(Object.keys(actual).sort(), Object.keys(expected).sort());
    assert.strictEqual(Object.prototype.hasOwnProperty.call(actual, '__proto__'), true);
    assert.deepEqual(actual, expected);
    var descriptor = Object.getOwnPropertyDescriptor(actual, '__proto__');
    assert.strictEqual(descriptor.writable, true);
    assert.strictEqual(descriptor.enumerable, true);
    assert.strictEqual(descriptor.configurable, true);
  }
  [
    {name: 'integer', type: 'int', value: 42},
    {name: 'null', type: 'null', value: null},
    {name: 'record', type: {type: 'record', name: 'Item', fields: [{name: 'text', type: 'string'}]}, value: {text: 'preserve'}}
  ].forEach(function (item) {
    test('binary and resolved ' + item.name + ' values', function () {
      var writer = Type.forSchema({type: 'map', values: item.type});
      var reader = Type.forSchema({type: 'map', values: item.type});
      var input = map(item.value);
      var bytes = writer.toBuffer(input);
      check(writer.fromBuffer(bytes), input);
      check(reader.fromBuffer(bytes, reader.createResolver(writer)), input);
      assert.strictEqual(Object.getPrototypeOf(input), Object.prototype);
    });
    test('cloned and JSON ' + item.name + ' values', function () {
      var type = Type.forSchema({type: 'map', values: item.type});
      var input = map(item.value);
      check(type.clone(input), input);
      check(type.fromString(type.toString(input)), input);
    });
  });
  test('nested maps preserve their own prototype keys', function () {
    var type = Type.forSchema({type: 'map', values: {type: 'map', values: 'string'}});
    var input = map(map('nested'));
    var decoded = type.fromBuffer(type.toBuffer(input));
    check(decoded, input);
    check(decoded.__proto__, input.__proto__);
    var cloned = type.clone(input);
    check(cloned, input);
    check(cloned.__proto__, input.__proto__);
  });
});
