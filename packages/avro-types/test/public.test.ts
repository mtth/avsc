import assert from 'node:assert/strict';

import {
  combineTypes,
  inferType,
  isType,
  LogicalType,
  parseType,
  ValidationError,
} from '@avro/types';

suite('public API', () => {
  interface Pet {
    name: string;
    age: number;
  }
  const pet = {
    type: 'record',
    name: 'Pet',
    fields: [
      {name: 'name', type: 'string'},
      {name: 'age', type: 'int', default: 0},
    ],
  } as const;
  test('record inputs and materialized defaults', () => {
    const type = parseType<Pet, Pick<Pet, 'name'>>(pet);
    const input = {name: 'Ada'};
    const decoded = type.binaryDecode(type.binaryEncode(input));
    expect(decoded.age).toBe(0);
    expect(type.jsonEncode(input)).toEqual({...input, age: 0});
    expect(type.jsonEncode(decoded, {omitDefaultValues: true})).toEqual(input);
    expect(type.jsonDecode(input)).toEqual(decoded);
    expect(type.clone(input)).toEqual(decoded);
    expect(type.binaryDecodeAt(new Uint8Array()).offset).toBe(-1);
  });
  test('binarySkipAt skips exactly one value from an offset', () => {
    const type = parseType<Pet, Pick<Pet, 'name'>>(pet);
    const bytes = type.binaryEncode({name: 'Ada'});
    const pair = Buffer.concat([bytes, bytes]);
    expect(type.binarySkipAt(pair)).toBe(bytes.length);
    expect(type.binarySkipAt(pair, bytes.length)).toBe(pair.length);
    expect(type.binarySkipAt(pair.subarray(0, -1), bytes.length)).toBe(-1);
    expect(parseType('null').binarySkipAt(pair, 1)).toBe(1);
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
    const reader = parseType<Pet, Pick<Pet, 'name'>>(pet);
    const resolver = reader.createResolver(writer);
    expect(reader.jsonDecode({name: 'Ada'}, resolver).age).toBe(0);
  });
  test('factory hooks see nested paths and namespaces', () => {
    const paths: unknown[] = [];
    parseType(
      {...pet, namespace: 'a'},
      {
        typeHook(s, _opts, scope) {
          if (typeof s === 'string') {
            paths.push([scope.namespace, ...scope.path]);
          }
        },
      }
    );
    expect(paths).toEqual([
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
            expect(parseType<Pet, Pick<Pet, 'name'>>(pet).name).toBe('Pet');
          }
        },
      }
    );
    expect(type.jsonDecode(1)).toEqual(new Date(1));
    expect(type.jsonEncode(new Date(1))).toBe(1);
    expect(isType(type, 'logical')).toBeTruthy();
  });
  test('field names are independent of record methods', () => {
    const fields = [
      'clone',
      'isValid',
      'wrap',
      'compare',
      'toString',
      'constructor',
      '__proto__',
      'binaryEncode',
    ].map((name) => ({name, type: 'string' as const}));
    const type = parseType<Record<string, string>>({
      type: 'record',
      name: 'Names',
      fields,
    });
    const data = Object.fromEntries(fields.map(({name}) => [name, name]));
    const buf = type.binaryEncode(data);
    for (const value of [
      type.binaryDecode(buf),
      type.binaryDecode(buf, type.createResolver(type)),
      type.jsonDecode(data),
      type.clone(data),
    ]) {
      assert.deepEqual(value, data);
      expect(Object.getPrototypeOf(value)).toBe(Object.prototype);
    }
    const random = type.random();
    expect(Object.getPrototypeOf(random)).toBe(Object.prototype);
    expect(Object.keys(random)).toEqual(Object.keys(data));
  });
  test('only errors expose a record constructor', () => {
    const record = parseType(pet);
    assert(isType(record, 'record'));
    expect(record).not.toHaveProperty('recordConstructor');
    const error = parseType({...pet, type: 'error'});
    assert(isType(error, 'error'));
    expect(new error.recordConstructor('Ada')).toBeInstanceOf(Error);
  });
  test('JSON defaults use the schema representation only once', () => {
    const type = parseType<{payload: Uint8Array}>(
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
    expect(value.payload).toEqual(Uint8Array.of(97, 98, 99));
    expect(type.jsonEncode(value)).toEqual({
      payload: 'abc',
      status: {string: 'ok'},
    });
    expect(type.jsonEncode(value, {omitDefaultValues: true})).toEqual({});
  });
  test('runtime inference', () => {
    expect(
      isType(combineTypes([inferType(2), inferType(3)]), 'int')
    ).toBeTruthy();
  });
});
