'use strict';

const assert = require('node:assert/strict');
const {
  parseType,
  combineTypes,
  inferType,
  isType,
  LogicalType,
  ValidationError,
} = require('@avro/types');

suite('public API', () => {
  const pet = {
    type: 'record',
    name: 'Pet',
    fields: [
      {name: 'name', type: 'string'},
      {name: 'age', type: 'int', default: 0},
    ],
  };
  test('record inputs and materialized defaults', () => {
    const type = parseType(pet);
    const input = {name: 'Ada'};
    const decoded = type.binaryDecode(type.binaryEncode(input));
    assert.equal(decoded.age, 0);
    assert.deepEqual(type.jsonEncode(input), {...input, age: 0});
    assert.deepEqual(
      type.jsonEncode(decoded, {omitDefaultValues: true}),
      input
    );
    assert.deepEqual(type.jsonDecode(input), decoded);
    assert.deepEqual(type.clone(input), decoded);
    assert.equal(type.binaryDecodeAt(new Uint8Array()).offset, -1);
  });
  test('binarySkipAt skips exactly one value from an offset', () => {
    const type = parseType(pet);
    const bytes = type.binaryEncode({name: 'Ada'});
    const pair = Buffer.concat([bytes, bytes]);
    assert.equal(type.binarySkipAt(pair), bytes.length);
    assert.equal(type.binarySkipAt(pair, bytes.length), pair.length);
    assert.equal(type.binarySkipAt(pair.subarray(0, -1), bytes.length), -1);
    assert.equal(parseType('null').binarySkipAt(pair, 1), 1);
  });

  test('structured validation errors', () => {
    const type = parseType({type: 'array', items: pet});
    assert.throws(
      () => type.checkValid([{name: false, age: '3'}]),
      (err) => {
        assert(err instanceof ValidationError);
        assert.deepEqual(
          err.errors.map((e) => e.path),
          [
            ['0', 'name'],
            ['0', 'age'],
          ]
        );
        return true;
      }
    );
  });
  test('JSON resolution uses the writer schema', () => {
    const writer = parseType({...pet, fields: pet.fields.slice(0, 1)});
    const reader = parseType(pet);
    const resolver = reader.createResolver(writer);
    assert.equal(reader.jsonDecode({name: 'Ada'}, resolver).age, 0);
  });
  test('factory hooks see nested paths and namespaces', () => {
    const paths = [];
    parseType(
      {...pet, namespace: 'a'},
      {
        typeHook(s, opts, scope) {
          if (typeof s === 'string') {
            paths.push([scope.namespace, ...scope.path]);
          }
        },
      }
    );
    assert.deepEqual(paths, [
      ['a', 'name'],
      ['a', 'age'],
    ]);
  });
  test('logical type and reentrant parsing', () => {
    class DateType extends LogicalType {
      _fromValue(v) {
        return new Date(v);
      }
      _toValue(v) {
        return v.getTime();
      }
    }
    const type = parseType(
      {type: 'long', logicalType: 'time'},
      {
        logicalTypes: {time: DateType},
        assertLogicalTypes: true,
        typeHook(schema) {
          if (typeof schema === 'object') {
            assert.equal(parseType(pet).name, 'Pet');
          }
        },
      }
    );
    assert.deepEqual(type.jsonDecode(1), new Date(1));
    assert.equal(type.jsonEncode(new Date(1)), 1);
    assert(isType(type, 'logical'));
  });
  test('field names are independent of record methods', () => {
    const fields = [
      'clone',
      'isValid',
      'wrap',
      'compare',
      'toString',
      'binaryEncode',
    ].map((name) => ({name, type: 'string'}));
    const type = parseType({type: 'record', name: 'Names', fields});
    const data = Object.fromEntries(fields.map(({name}) => [name, name]));
    const value = type.binaryDecode(type.binaryEncode(data));
    assert.deepEqual({...value}, data);
    assert.deepEqual(Object.getOwnPropertyNames(Object.getPrototypeOf(value)), [
      'constructor',
    ]);
  });
  test('JSON defaults use the schema representation only once', () => {
    const type = parseType(
      {
        type: 'record',
        name: 'Data',
        fields: [
          {name: 'payload', type: 'bytes', default: 'abc'},
          {name: 'status', type: ['string', 'null'], default: 'ok'},
        ],
      },
      {wrapUnions: true}
    );
    const value = type.jsonDecode({});
    assert.deepEqual(value.payload, Uint8Array.of(97, 98, 99));
    assert.deepEqual(type.jsonEncode(value), {
      payload: 'abc',
      status: {string: 'ok'},
    });
    assert.deepEqual(type.jsonEncode(value, {omitDefaultValues: true}), {});
  });
  test('runtime inference', () => {
    assert(isType(combineTypes([inferType(2), inferType(3)]), 'int'));
  });
});
