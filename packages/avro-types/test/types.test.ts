import assert from 'assert';

import {internals as sut} from '../src/types.js';
import * as utils from '../src/utils.js';

const LogicalType = sut.builtins.LogicalType;
const Tap = utils.Tap;
// Internal tests exercise schema-specific members outside the public Type API.
const Type = sut.RealType as Omit<typeof sut.RealType, 'forSchema'> & {
  forSchema(schema: unknown, options?: object): any;
};
const builtins = sut.builtins;

suite('types', () => {
  suite('BooleanType', () => {
    const data = [
      {
        valid: [true, false],
        invalid: [null, 'hi', undefined, 1.5, 1e28, 123124123123213],
      },
    ];

    testType(builtins.BooleanType, data);

    test('to JSON', () => {
      const t = new builtins.BooleanType();
      expect(t.toJSON()).toBe('boolean');
    });

    test('compare buffers', () => {
      const t = new builtins.BooleanType();
      const bt = t.binaryEncode(true);
      const bf = t.binaryEncode(false);
      expect(t.binaryCompare(bt, bf)).toBe(1);
      expect(t.binaryCompare(bf, bt)).toBe(-1);
      expect(t.binaryCompare(bt, bt)).toBe(0);
    });

    test('get name', () => {
      const t = new builtins.BooleanType();
      expect(t.name).toBe(undefined);
      expect(t.branchName).toBe('boolean');
    });
  });

  suite('IntType', () => {
    const data = [
      {
        valid: [1, -3, 12314, 0, 1e9, -2147483648, 2147483647],
        invalid: [null, 'hi', undefined, 1.5, 1e28, 123124123123213],
      },
    ];

    testType(builtins.IntType, data);

    test('reject oversized integers when reading and comparing', () => {
      const type = Type.forSchema('int');
      const buf = new Uint8Array([128, 128, 128, 128, 16]);
      expect(() => type.binaryDecode(buf)).toThrow(/invalid int encoding/);
      expect(() => type.binaryCompare(buf, buf)).toThrow(
        /invalid int encoding/
      );
    });

    test('toBuffer int', () => {
      const type = Type.forSchema('int');
      expect(type.binaryDecode(Buffer.from([0x80, 0x01]))).toBe(64);
      expect(Buffer.from([0]).equals(type.binaryEncode(0))).toBeTruthy();
    });

    test('resolve int > long', () => {
      const intType = Type.forSchema('int');
      const longType = Type.forSchema('long');
      const buf = intType.binaryEncode(123);
      expect(longType.binaryDecode(buf, longType.createResolver(intType))).toBe(
        123
      );
    });

    test('resolve int > U[null, int]', () => {
      const wt = Type.forSchema('int');
      const rt = Type.forSchema(['null', 'int']);
      const buf = wt.binaryEncode(123);
      expect(rt.binaryDecode(buf, rt.createResolver(wt))).toEqual(123);
    });

    test('resolve int > W[null, int]', () => {
      const wt = Type.forSchema('int');
      const rt = Type.forSchema(['null', 'int'], {wrapUnions: true});
      const buf = wt.binaryEncode(123);
      expect(rt.binaryDecode(buf, rt.createResolver(wt))).toEqual({int: 123});
    });

    test('resolve int > float', () => {
      const wt = Type.forSchema('int');
      const rt = Type.forSchema('float');
      const buf = wt.binaryEncode(123);
      expect(rt.binaryDecode(buf, rt.createResolver(wt))).toEqual(123);
    });

    test('resolve int > double', () => {
      const wt = Type.forSchema('int');
      const rt = Type.forSchema('double');
      const n = Math.pow(2, 30) + 1;
      const buf = wt.binaryEncode(n);
      expect(rt.binaryDecode(buf, rt.createResolver(wt))).toEqual(n);
    });

    test('toString', () => {
      expect(Type.forSchema('int').toString()).toBe('"int"');
    });

    test('clone', () => {
      const t = Type.forSchema('int');
      expect(t.clone(123)).toBe(123);
      expect(t.clone(123, {})).toBe(123);
      expect(() => {
        t.clone('');
      }).toThrow();
    });

    test('resolve invalid', () => {
      expect(() => {
        getResolver('int', 'long');
      }).toThrow();
    });
  });

  suite('LongType', () => {
    const data = [
      {
        valid: [1, -3, 12314, 4503599627370496],
        invalid: [null, 'hi', undefined, 9007199254740990, 1.3, 1e67],
      },
    ];

    testType(builtins.LongType, data);

    test('resolve invalid', () => {
      expect(() => {
        getResolver('long', 'double');
      }).toThrow();
    });

    test('resolve long > float', () => {
      const t1 = Type.forSchema('long');
      const t2 = Type.forSchema('float');
      const n = 4503599627370496; // Number.MAX_SAFE_INTEGER / 2
      const buf = t1.binaryEncode(n);
      const f = t2.binaryDecode(buf, t2.createResolver(t1));
      expect(Math.abs(f - n) / n < 1e-7).toBeTruthy();
      expect(t2.isValid(f)).toBeTruthy();
    });

    test('resolve a large negative long to an exact double', () => {
      const reader = Type.forSchema('double');
      const resolver = reader.createResolver(Type.forSchema('long'));
      const buf = Buffer.from('8380808080808020', 'hex');
      expect(reader.binaryDecode(buf, resolver)).toBe(-(2 ** 53 + 2));
    });

    test('large signed longs retain the zigzag sign bit', () => {
      const tap = Tap.withCapacity(10);
      const buf = Buffer.from('8180808080808010', 'hex');
      expect(new Tap(buf).readLong()).toBe(-4503599627370497);
      tap.writeLong(-4503599627370497);
      expect(tap.toBuffer()).toEqual(buf);
      [-9007199254740990, 9007199254740990].forEach((n) => {
        tap.pos = 0;
        tap.writeLong(n);
        expect(new Tap(tap.toBuffer()).readLong()).toBe(n);
      });
    });

    test('retry incomplete longs before checking precision', () => {
      const type = Type.forSchema('long');
      const buf = new Uint8Array(9);
      buf.fill(0xff);
      expect(type.binaryDecodeAt(buf).offset).toBe(-1);
    });

    test('precision loss', () => {
      const type = Type.forSchema('long');
      const buf = Buffer.from([0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x20]);
      expect(() => {
        type.binaryDecode(buf);
      }).toThrow();
    });

    test('using missing methods', () => {
      expect(() => {
        builtins.LongType.__with();
      }).toThrow();
    });
  });

  suite('StringType', () => {
    const data = [
      {
        valid: [
          '',
          'hi',
          'ᚠᛇᚻ᛫ᛒᛦᚦ᛫ᚠᚱᚩᚠᚢᚱ᛫ᚠᛁᚱᚪ᛫ᚷᛖᚻᚹᛦᛚᚳᚢᛗ',
          'Sîne klâwen durh die wolken sint geslagen',
          ' ვეპხის ტყაოსანი შოთა რუსთაველი ',
          '私はガラスを食べられます。それは私を傷つけません。',
          'ฉันกินกระจกได้ แต่มันไม่ทำให้ฉันเจ็บ',
          '\ud800\udfff',
        ],
        invalid: [null, undefined, 1, 0],
      },
    ];

    testType(builtins.StringType, data);

    test('compare strings in Unicode code point order', () => {
      const t = Type.forSchema('string');
      const values = [
        '',
        'a',
        'ab',
        'z',
        '\ud7ff',
        '\ue000',
        '\uffff',
        '\ud800\udc00',
        '\ud83d\ude00',
        '\ud83d\ude01',
        '\udbff\udfff',
      ];
      values.forEach((a, i) => {
        values.forEach((b, j) => {
          const order = i === j ? 0 : i < j ? -1 : 1;
          expect(t.compare(a, b)).toBe(order);
          expect(t.compare('prefix' + a, 'prefix' + b)).toBe(order);
          expect(t.binaryCompare(t.binaryEncode(a), t.binaryEncode(b))).toBe(
            order
          );
        });
      });
    });

    test('fromBuffer string', () => {
      const type = Type.forSchema('string');
      const buf = Buffer.from([0x06, 0x68, 0x69, 0x21]);
      const s = 'hi!';
      expect(type.binaryDecode(buf)).toBe(s);
      expect(buf.equals(type.binaryEncode(s))).toBeTruthy();
    });

    test('toBuffer string', () => {
      const type = Type.forSchema('string');
      const buf = Buffer.from([0x06, 0x68, 0x69, 0x21]);
      expect(buf.equals(type.binaryEncode('hi!', 1))).toBeTruthy();
    });

    test('resolve string > bytes', () => {
      const stringT = Type.forSchema('string');
      const bytesT = Type.forSchema('bytes');
      const buf = stringT.binaryEncode('\x00\x01');
      expect(bytesT.binaryDecode(buf, bytesT.createResolver(stringT))).toEqual(
        Buffer.from([0, 1])
      );
    });

    test('encode resize', () => {
      const t = Type.forSchema('string');
      const s = 'hello';
      let b, pos;
      b = Buffer.alloc(2);
      pos = t.binaryEncodeAt(s, b);
      expect(pos < 0).toBeTruthy();
      b = Buffer.alloc(b.length - pos);
      pos = t.binaryEncodeAt(s, b);
      expect(pos >= 0).toBeTruthy();
      expect(s).toBe(t.binaryDecode(b)); // Also checks exact length match.
    });
  });

  suite('NullType', () => {
    const data = [
      {
        schema: 'null',
        valid: [null],
        invalid: [0, 1, 'hi', undefined],
      },
    ];

    testType(builtins.NullType, data);

    test('wrap', () => {
      const t = Type.forSchema('null');
      expect(t.wrap(null)).toBe(null);
    });
  });

  suite('FloatType', () => {
    const data = [
      {
        valid: [1, -3, 123e7],
        invalid: [null, 'hi', undefined],
        check(a, b) {
          expect(floatEquals(a, b)).toBeTruthy();
        },
      },
    ];

    testType(builtins.FloatType, data);

    test('compare buffer', () => {
      const t = Type.forSchema('float');
      const b1 = t.binaryEncode(0.5);
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode(-0.75);
      expect(t.binaryCompare(b1, b2)).toBe(1);
      const b3 = t.binaryEncode(175);
      expect(t.binaryCompare(b1, b3)).toBe(-1);
    });

    test('resolver float > float', () => {
      expect(() => {
        getResolver('float', 'float');
      }).not.toThrow();
    });

    test('resolver double > float', () => {
      expect(() => {
        getResolver('float', 'double');
      }).toThrow();
    });

    test('jsonDecode', () => {
      const t = Type.forSchema('float');
      const f = t.jsonDecode(JSON.parse('3.1'));
      expect(t.isValid(f)).toBeTruthy();
    });

    test('clone from double', () => {
      const t = Type.forSchema('float');
      const d = 3.1;
      const f = t.clone(d);
      expect(t.isValid(f)).toBeTruthy();
    });
  });

  suite('DoubleType', () => {
    const data = [
      {
        valid: [1, -3.4, 12314e31, 5e37],
        invalid: [null, 'hi', undefined],
        check(a, b) {
          expect(floatEquals(a, b), '' + [a, b]).toBeTruthy();
        },
      },
    ];

    testType(builtins.DoubleType, data);

    test('resolver string > double', () => {
      expect(() => {
        getResolver('double', 'string');
      }).toThrow();
    });

    test('compare buffer', () => {
      const t = Type.forSchema('double');
      const b1 = t.binaryEncode(0.5);
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode(-0.75);
      expect(t.binaryCompare(b1, b2)).toBe(1);
      const b3 = t.binaryEncode(175);
      expect(t.binaryCompare(b1, b3)).toBe(-1);
    });
  });

  suite('BytesType', () => {
    const data = [
      {
        valid: [Buffer.alloc(1), Buffer.from('abc')],
        invalid: [null, 'hi', undefined, 1, 0, -3.5],
      },
    ];

    testType(builtins.BytesType, data);

    test('bytes and fixed after failed reads', () => {
      const bytes = Type.forSchema('bytes');
      const fixed = Type.forSchema({type: 'fixed', name: 'Pair', size: 2});
      const invalid = new Uint8Array(10);
      invalid.fill(0x80);
      expect(() => {
        bytes.binaryDecode(invalid);
      }).toThrow(/long encoding/);
      const buf = Buffer.from([4, 1, 2]);
      expect(bytes.binaryDecodeAt(buf.slice(0, 2)).offset).toBe(-1);
      expect(bytes.binaryDecode(buf)).toEqual(Buffer.from([1, 2]));
      const pair = Buffer.from([3, 4]);
      expect(fixed.binaryDecode(pair)).toEqual(pair);
    });

    test('promote only valid UTF-8 bytes to strings', () => {
      const writer = Type.forSchema('bytes');
      const reader = Type.forSchema('string');
      const resolver = reader.createResolver(writer);
      const buf = writer.binaryEncode(new Uint8Array([0xc3]));
      expect(
        reader.binaryDecodeAt(buf.subarray(0, 1), 0, resolver).offset
      ).toBe(-1);
      expect(() => reader.binaryDecode(buf, resolver)).toThrow(TypeError);
      for (const str of ['', '\x00\x01', '\ufeffé']) {
        const valid = writer.binaryEncode(Buffer.from(str));
        expect(reader.binaryDecode(valid, resolver)).toBe(str);
      }
    });

    test('clone', () => {
      const t = Type.forSchema('bytes');
      const s = '\x01\x02';
      const buf = Buffer.from(s);
      let clone;
      clone = t.clone(buf);
      expect(clone).toEqual(buf);
      clone = t.clone(buf, {});
      expect(clone).toEqual(buf);
      clone[0] = 0;
      expect(buf[0]).toBe(1);
      expect(() => {
        t.clone(s);
      }).toThrow();
      clone = t.clone(buf.toJSON(), {coerceBuffers: true});
      expect(clone).toEqual(buf);
      expect(() => {
        t.clone(1, {coerceBuffers: true});
      }).toThrow();
    });

    test('jsonDecode', () => {
      const t = Type.forSchema('bytes');
      const s = '\x01\x02';
      const buf = Buffer.from(s);
      let clone;
      clone = t.jsonDecode(JSON.parse(JSON.stringify(s)));
      expect(clone).toEqual(buf);
      clone = t.jsonDecode(s);
      expect(clone).toEqual(buf);
    });

    test('compare', () => {
      const t = Type.forSchema('bytes');
      const b1 = t.binaryEncode(Buffer.from([0, 2]));
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode(Buffer.from([0, 2, 3]));
      expect(t.binaryCompare(b1, b2)).toBe(-1);
      const b3 = t.binaryEncode(Buffer.from([1]));
      expect(t.binaryCompare(b3, b1)).toBe(1);
    });
  });

  suite('string and bytes union resolution', () => {
    for (const wrapUnions of [false, true]) {
      test(`use the first matching branch with wrapUnions=${wrapUnions}`, () => {
        const strings = Type.forSchema(['string', 'bytes'], {wrapUnions});
        const binary = Type.forSchema(['bytes', 'string'], {wrapUnions});
        const bytes = new Uint8Array([0xff]);
        const value = wrapUnions ? {bytes} : bytes;
        const buf = strings.binaryEncode(value);
        expect(strings.binaryDecode(buf)).toEqual(value);
        expect(() =>
          strings.binaryDecode(buf, strings.createResolver(strings))
        ).toThrow(TypeError);
        const resolver = binary.createResolver(strings);
        expect(binary.binaryDecode(buf, resolver)).toEqual(value);
        const text = wrapUnions ? {string: 'hi'} : 'hi';
        const encoded = strings.binaryEncode(text);
        const utf8 = new Uint8Array([104, 105]);
        expect(binary.binaryDecode(encoded, resolver)).toEqual(
          wrapUnions ? {bytes: utf8} : utf8
        );
      });
    }
  });

  suite('UnwrappedUnionType', () => {
    const data = [
      {
        name: 'null & string',
        schema: ['null', 'string'],
        valid: [null, 'hi'],
        invalid: [undefined, {string: 'hi'}],
        check: assert.deepEqual,
      },
      {
        name: 'qualified name',
        schema: ['null', {type: 'fixed', name: 'a.B', size: 2}],
        valid: [null, Buffer.alloc(2)],
        invalid: [{'a.B': Buffer.alloc(2)}],
        check: assert.deepEqual,
      },
      {
        name: 'array int',
        schema: ['int', {type: 'array', items: 'int'}],
        valid: [1, [1, 3]],
        invalid: [null, 'hi', {array: [2]}],
        check: assert.deepEqual,
      },
      {
        name: 'null',
        schema: ['null'],
        valid: [null],
        invalid: [{array: ['a']}, [4], 'null'],
        check: assert.deepEqual,
      },
    ];

    const schemas = [
      {},
      [],
      ['null', 'null'],
      ['int', 'long'],
      ['fixed', 'bytes'],
      [{name: 'Letter', type: 'enum', symbols: ['A', 'B']}, 'string'],
      ['null', {type: 'map', values: 'int'}, {type: 'map', values: 'long'}],
      ['null', ['int', 'string']],
    ];

    testType(builtins.UnwrappedUnionType, data, schemas);

    test('getTypes', () => {
      const t = new builtins.UnwrappedUnionType(['null', 'int']);
      const ts = t.types;
      expect(ts[0].equals(Type.forSchema('null'))).toBeTruthy();
      expect(ts[1].equals(Type.forSchema('int'))).toBeTruthy();
    });

    test('getTypeName', () => {
      const t = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(t.name).toBe(undefined);
      expect(t.branchName).toBe(undefined);
      expect(t.typeName).toBe('union:unwrapped');
    });

    test('invalid read', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(() => {
        type.binaryDecode(Buffer.from([4]));
      }).toThrow();
    });

    test('missing bucket write', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(() => {
        type.binaryEncode('hi');
      }).toThrow();
    });

    test('invalid bucket write', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(() => {
        type.binaryEncode(2.5);
      }).toThrow();
    });

    test('jsonDecode', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(type.jsonDecode(JSON.parse('null'))).toBe(null);
      expect(type.jsonDecode(JSON.parse('{"int": 48}'))).toEqual(48);
      expect(() => {
        type.jsonDecode(JSON.parse('48'));
      }).toThrow();
      expect(() => {
        type.jsonDecode(JSON.parse('{"long": 48}'));
      }).toThrow();
    });

    test('toString', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(JSON.stringify(type.jsonEncode(null))).toBe('null');
      expect(JSON.stringify(type.jsonEncode(48))).toEqual('{"int":48}');
      expect(() => {
        JSON.stringify(type.jsonEncode(2.5));
      }).toThrow();
    });

    test('non wrapped write', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(type.binaryEncode(23)).toEqual(Buffer.from([2, 46]));
      expect(type.binaryEncode(null)).toEqual(Buffer.from([0]));
    });

    test('coerce buffers', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'bytes']);
      const obj = {type: 'Buffer', data: [1, 2]};
      expect(() => {
        type.clone(obj);
      }).toThrow();
      expect(type.clone(obj, {coerceBuffers: true})).toEqual(
        Buffer.from([1, 2])
      );
      expect(type.clone(null, {coerceBuffers: true})).toEqual(null);
    });

    test('wrapped write', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(() => {
        type.binaryEncode({int: 1});
      }).toThrow();
    });

    test('to JSON', () => {
      const type = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(JSON.stringify(type)).toBe('["null","int"]');
      expect(type.inspect()).toBe('<UnwrappedUnionType ["null","int"]>');
    });

    test('resolve int to [string, long]', () => {
      const t1 = Type.forSchema('int');
      const t2 = new builtins.UnwrappedUnionType(['string', 'long']);
      const a = t2.createResolver(t1);
      const buf = t1.binaryEncode(23);
      expect(t2.binaryDecode(buf, a)).toEqual(23);
    });

    test('resolve null to [null, int]', () => {
      const t1 = Type.forSchema('null');
      const t2 = new builtins.UnwrappedUnionType(['null', 'int']);
      const a = t2.createResolver(t1);
      expect(t2.binaryDecode(Buffer.alloc(0), a)).toEqual(null);
    });

    test('resolve [string, int] to unwrapped [float, bytes]', () => {
      const t1 = new builtins.WrappedUnionType(['string', 'int']);
      const t2 = new builtins.UnwrappedUnionType(['float', 'bytes']);
      const a = t2.createResolver(t1);
      let buf;
      buf = t1.binaryEncode({string: 'hi'});
      expect(t2.binaryDecode(buf, a)).toEqual(Buffer.from('hi'));
      buf = t1.binaryEncode({int: 1});
      expect(t2.binaryDecode(buf, a)).toEqual(1);
    });

    test('clone', () => {
      const t = new builtins.UnwrappedUnionType([
        'null',
        {type: 'map', values: 'int'},
      ]);
      const o = {int: 1};
      expect(t.clone(null)).toBe(null);
      let c;
      c = t.clone(o);
      expect(c).toEqual(o);
      c = t.clone(o, {});
      expect(c).toEqual(o);
      c.int = 2;
      expect(o.int).toBe(1);
      expect(() => {
        t.clone([]);
      }).toThrow();
      expect(() => {
        t.clone([], {});
      }).toThrow();
      expect(() => {
        t.clone(undefined);
      }).toThrow();
    });

    test('invalid null', () => {
      const t = new builtins.UnwrappedUnionType(['string', 'int']);
      expect(() => {
        t.jsonDecode(JSON.parse('null'));
      }).toThrow(/invalid/);
    });

    test('invalid multiple keys', () => {
      const t = new builtins.UnwrappedUnionType(['null', 'int']);
      const o: Record<string, number> = {int: 2};
      expect(t.jsonDecode(JSON.parse(JSON.stringify(o)))).toBe(2);
      o.foo = 3;
      expect(() => {
        t.jsonDecode(JSON.parse(JSON.stringify(o)));
      }).toThrow();
    });

    test('clone named type', () => {
      const t = Type.forSchema(
        {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'id1', type: {name: 'an.Id', type: 'fixed', size: 1}},
            {name: 'id2', type: ['null', 'an.Id']},
          ],
        },
        {wrapUnions: false}
      );
      const b = Buffer.from([0]);
      const o = {id1: b, id2: b};
      expect(t.clone(o)).toEqual(o);
    });

    test('compare buffers', () => {
      const t = new builtins.UnwrappedUnionType(['null', 'double']);
      const b1 = t.binaryEncode(null);
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode(4);
      expect(t.binaryCompare(b2, b1)).toBe(1);
      expect(t.binaryCompare(b1, b2)).toBe(-1);
      const b3 = t.binaryEncode(6);
      expect(t.binaryCompare(b3, b2)).toBe(1);
    });

    test('compare', () => {
      const t = new builtins.UnwrappedUnionType(['null', 'int']);
      expect(t.compare(null, 3)).toBe(-1);
      expect(t.compare(null, null)).toBe(0);
      expect(() => {
        t.compare('hi', 2);
      }).toThrow();
      expect(() => {
        t.compare(null, 'hey');
      }).toThrow();
    });

    test('wrap', () => {
      const t = new builtins.UnwrappedUnionType(['null', 'double']);
      expect(() => {
        t.wrap(1.0);
      }).toThrow(/directly/);
    });
  });

  suite('WrappedUnionType', () => {
    const data = [
      {
        name: 'null & string',
        schema: ['null', 'string'],
        valid: [null, {string: 'hi'}],
        invalid: ['null', undefined, {string: 1}],
        check: assert.deepEqual,
      },
      {
        name: 'qualified name',
        schema: ['null', {type: 'fixed', name: 'a.B', size: 2}],
        valid: [null, {'a.B': Buffer.alloc(2)}],
        invalid: [Buffer.alloc(2)],
        check: assert.deepEqual,
      },
      {
        name: 'array int',
        schema: ['int', {type: 'array', items: 'int'}],
        valid: [{int: 1}, {array: [1, 3]}],
        invalid: [null, 2, {array: ['a']}, [4], 2],
        check: assert.deepEqual,
      },
      {
        name: 'null',
        schema: ['null'],
        valid: [null],
        invalid: [{array: ['a']}, [4], 'null'],
        check: assert.deepEqual,
      },
    ];

    const schemas = [
      {},
      [],
      ['null', 'null'],
      ['null', {type: 'map', values: 'int'}, {type: 'map', values: 'long'}],
      ['null', ['int', 'string']],
    ];

    testType(builtins.WrappedUnionType, data, schemas);

    test('getTypes', () => {
      const t = Type.forSchema(['null', 'int']);
      const ts = t.types;
      expect(ts[0].equals(Type.forSchema('null'))).toBeTruthy();
      expect(ts[1].equals(Type.forSchema('int'))).toBeTruthy();
    });

    test('get branch type', () => {
      const type = new builtins.WrappedUnionType(['null', 'int']);
      const buf = type.binaryEncode({int: 48});
      const branchType = type.binaryDecode(buf).constructor.type;
      expect(branchType instanceof builtins.IntType).toBeTruthy();
    });

    test('missing name write', () => {
      const type = new builtins.WrappedUnionType(['null', 'int']);
      expect(() => {
        type.binaryEncode({b: 'a'});
      }).toThrow();
    });

    test('read invalid index', () => {
      const type = new builtins.WrappedUnionType(['null', 'int']);
      const buf = Buffer.from([1, 0]);
      expect(() => {
        type.binaryDecode(buf);
      }).toThrow();
    });

    test('non wrapped write', () => {
      const type = new builtins.WrappedUnionType(['null', 'int']);
      expect(() => {
        type.binaryEncode(1, true);
      }).toThrow(Error);
    });

    test('to JSON', () => {
      const type = new builtins.WrappedUnionType(['null', 'int']);
      expect(JSON.stringify(type)).toBe('["null","int"]');
    });

    test('resolve int to [long, int]', () => {
      const t1 = Type.forSchema('int');
      const t2 = new builtins.WrappedUnionType(['long', 'int']);
      const a = t2.createResolver(t1);
      const buf = t1.binaryEncode(23);
      expect(t2.binaryDecode(buf, a)).toEqual({long: 23});
    });

    test('resolve null to [null, int]', () => {
      const t1 = Type.forSchema('null');
      const t2 = new builtins.WrappedUnionType(['null', 'int']);
      const a = t2.createResolver(t1);
      expect(t2.binaryDecode(Buffer.alloc(0), a)).toEqual(null);
    });

    test('resolve [string, int] to [long, bytes]', () => {
      const t1 = new builtins.WrappedUnionType(['string', 'int']);
      const t2 = new builtins.WrappedUnionType(['long', 'bytes']);
      const a = t2.createResolver(t1);
      let buf;
      buf = t1.binaryEncode({string: 'hi'});
      expect(t2.binaryDecode(buf, a)).toEqual({bytes: Buffer.from('hi')});
      buf = t1.binaryEncode({int: 1});
      expect(t2.binaryDecode(buf, a)).toEqual({long: 1});
    });

    test('resolve unwrapped [string, int] to [long, bytes]', () => {
      const t1 = new builtins.UnwrappedUnionType(['string', 'int']);
      const t2 = new builtins.WrappedUnionType(['long', 'bytes']);
      const a = t2.createResolver(t1);
      let buf;
      buf = t1.binaryEncode('hi');
      expect(t2.binaryDecode(buf, a)).toEqual({bytes: Buffer.from('hi')});
      buf = t1.binaryEncode(1);
      expect(t2.binaryDecode(buf, a)).toEqual({long: 1});
    });

    test('clone', () => {
      const t = new builtins.WrappedUnionType(['null', 'int']);
      const o = {int: 1};
      expect(t.clone(null)).toBe(null);
      let c;
      c = t.clone(o);
      expect(c).toEqual(o);
      c = t.clone(o, {});
      expect(c).toEqual(o);
      c.int = 2;
      expect(o.int).toBe(1);
      expect(() => {
        t.clone([]);
      }).toThrow();
      expect(() => {
        t.clone([], {});
      }).toThrow();
      expect(() => {
        t.clone(undefined);
      }).toThrow();
    });

    test('clone and wrap', () => {
      const t = new builtins.WrappedUnionType(['string', 'int']);
      let o;
      o = t.clone('hi', {wrapUnions: true});
      expect(o).toEqual({string: 'hi'});
      o = t.clone(3, {wrapUnions: true});
      expect(o).toEqual({int: 3});
      expect(() => {
        t.clone(null, {wrapUnions: 2});
      }).toThrow();
    });

    test('unwrap', () => {
      const t = new builtins.WrappedUnionType(['string', 'int']);
      const v = t.clone({string: 'hi'});
      expect(v.unwrap()).toBe('hi');
    });

    test('invalid multiple keys', () => {
      const t = new builtins.WrappedUnionType(['null', 'int']);
      const o: Record<string, number> = {int: 2};
      expect(t.isValid(o)).toBeTruthy();
      o.foo = 3;
      expect(!t.isValid(o)).toBeTruthy();
    });

    test('clone multiple keys', () => {
      const t = new builtins.WrappedUnionType(['null', 'int']);
      const o = {int: 2, foo: 3};
      expect(() => {
        t.clone(o);
      }).toThrow();
      expect(() => {
        t.clone(o, {});
      }).toThrow();
    });

    test('clone qualify names', () => {
      const t = Type.forSchema(
        {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'id1', type: {name: 'an.Id', type: 'fixed', size: 1}},
            {name: 'id2', type: ['null', 'an.Id']},
          ],
        },
        {wrapUnions: true}
      );
      const b = Buffer.from([0]);
      const o = {id1: b, id2: {Id: b}};
      const c = {id1: b, id2: {'an.Id': b}};
      expect(() => {
        t.clone(o, {});
      }).toThrow();
      expect(t.clone(o, {qualifyNames: true})).toEqual(c);
    });

    test('clone invalid qualified names', () => {
      const t = Type.forSchema(
        {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'id1', type: {name: 'Id', type: 'fixed', size: 1}},
            {name: 'id2', type: ['null', 'Id']},
          ],
        },
        {wrapUnions: true}
      );
      const b = Buffer.from([0]);
      const o = {id1: b, id2: {'an.Id': b}};
      expect(() => {
        t.clone(o);
      }).toThrow();
      expect(() => {
        t.clone(o, {});
      }).toThrow();
    });

    test('compare buffers', () => {
      const t = new builtins.WrappedUnionType(['null', 'double']);
      const b1 = t.binaryEncode(null);
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode({double: 4});
      expect(t.binaryCompare(b2, b1)).toBe(1);
      expect(t.binaryCompare(b1, b2)).toBe(-1);
      const b3 = t.binaryEncode({double: 6});
      expect(t.binaryCompare(b3, b2)).toBe(1);
    });

    test('compare', () => {
      let t;
      t = new builtins.WrappedUnionType(['null', 'int']);
      expect(t.compare(null, {int: 3})).toBe(-1);
      expect(t.compare(null, null)).toBe(0);
      t = new builtins.WrappedUnionType(['int', 'float']);
      expect(t.compare({int: 2}, {float: 0.5})).toBe(-1);
      expect(t.compare({int: 20}, {int: 5})).toBe(1);
    });

    test('isValid hook', () => {
      const t = new builtins.WrappedUnionType(['null', 'int']);
      const paths: unknown[] = [];
      expect(t.isValid(null, {errorHook: hook})).toBeTruthy();
      expect(t.isValid({int: 1}, {errorHook: hook})).toBeTruthy();
      expect(!paths.length).toBeTruthy();
      expect(!t.isValid({int: 'hi'}, {errorHook: hook})).toBeTruthy();
      expect(paths).toEqual([['int']]);

      function hook(path) {
        paths.push(path);
      }
    });

    // via https://github.com/mtth/avsc/pull/469
    test('synthetic constructor', () => {
      const name = 'Foo';
      const type = Type.forSchema([
        'null',
        {
          type: 'record',
          name: `test.${name}`,
          fields: [{name: 'id', type: 'string'}],
        },
      ]);

      const data = {id: 'abc'};
      const roundtripped = type.binaryDecode(type.binaryEncode(data));
      expect(roundtripped.constructor.name).toBe(name);
      expect(roundtripped).toEqual(data);
    });
  });

  suite('EnumType', () => {
    const data = [
      {
        name: 'single symbol',
        schema: {name: 'Foo', symbols: ['HI']},
        valid: ['HI'],
        invalid: ['HEY', null, undefined, 0],
      },
      {
        name: 'number-ish as symbol',
        schema: {name: 'Foo', symbols: ['HI', 'A0']},
        valid: ['HI', 'A0'],
        invalid: ['HEY', null, undefined, 0, 'a0'],
      },
    ];

    const schemas = [
      {name: 'Foo', symbols: []},
      {name: 'Foo'},
      {name: 'G', symbols: ['0']},
    ];

    testType(builtins.EnumType, data, schemas);

    test('get full name', () => {
      const t = Type.forSchema({
        type: 'enum',
        symbols: ['A', 'B'],
        name: 'Letter',
        namespace: 'latin',
      });
      expect(t.name).toBe('latin.Letter');
      expect(t.branchName).toBe('latin.Letter');
    });

    test('get aliases', () => {
      const t = Type.forSchema({
        type: 'enum',
        symbols: ['A', 'B'],
        name: 'Letter',
        namespace: 'latin',
        aliases: ['Character', 'alphabet.Letter'],
      });
      const aliases = t.aliases;
      expect(aliases).toEqual(['latin.Character', 'alphabet.Letter']);
      aliases.push('Char');
      expect(t.aliases.length).toBe(3);
    });

    test('get symbols', () => {
      const t = Type.forSchema({
        type: 'enum',
        symbols: ['A', 'B'],
        name: 'Letter',
      });
      const symbols = t.symbols;
      expect(symbols).toEqual(['A', 'B']);
    });

    test('duplicate symbol', () => {
      expect(() => {
        Type.forSchema({type: 'enum', symbols: ['A', 'B', 'A'], name: 'B'});
      }).toThrow();
    });

    test('missing name', () => {
      const schema = {type: 'enum', symbols: ['A', 'B']};
      const t = Type.forSchema(schema);
      expect(t.name).toBe(undefined);
      expect(t.branchName).toBe('enum');
      expect(() => {
        Type.forSchema(schema, {noAnonymousTypes: true});
      }).toThrow();
    });

    test('write invalid', () => {
      const type = Type.forSchema({type: 'enum', symbols: ['A'], name: 'a'});
      expect(() => {
        type.binaryEncode('B');
      }).toThrow();
    });

    test('read invalid index', () => {
      const type = new builtins.EnumType({
        type: 'enum',
        symbols: ['A'],
        name: 'a',
      });
      const buf = Buffer.from([2]);
      expect(() => {
        type.binaryDecode(buf);
      }).toThrow();
    });

    test('resolve', () => {
      let t1, t2, buf, resolver;
      t1 = newEnum('Foo', ['bar', 'baz']);
      t2 = newEnum('Foo', ['bar', 'baz']);
      resolver = t1.createResolver(t2);
      buf = t2.binaryEncode('bar');
      expect(t1.binaryDecode(buf, resolver)).toBe('bar');
      t2 = newEnum('Foo', ['baz', 'bar']);
      buf = t2.binaryEncode('bar');
      resolver = t1.createResolver(t2);
      expect(t1.binaryDecode(buf)).not.toBe('bar');
      expect(t1.binaryDecode(buf, resolver)).toBe('bar');
      t1 = newEnum('Foo2', ['foo', 'baz', 'bar'], ['Foo']);
      resolver = t1.createResolver(t2);
      expect(t1.binaryDecode(buf, resolver)).toBe('bar');
      expect(() => {
        t1.createResolver(newEnum('Foo2', ['bar', 'baz', 'bax']));
      }).toThrow();
      expect(() => {
        t1.createResolver(newEnum('Foo3', ['foo', 'bar']));
      }).toThrow();
      expect(() => {
        t1.createResolver(Type.forSchema('int'));
      }).toThrow();
      function newEnum(name, symbols, aliases?, namespace?) {
        const obj: Record<string, unknown> = {type: 'enum', name, symbols};
        if (aliases !== undefined) {
          obj.aliases = aliases;
        }
        if (namespace !== undefined) {
          obj.namespace = namespace;
        }
        return new builtins.EnumType(obj);
      }
    });

    test('resolve with default', () => {
      const wt = new builtins.EnumType({name: 'W', symbols: ['A', 'B']});
      const rt = new builtins.EnumType({
        name: 'W',
        symbols: ['D', 'A', 'C'],
        default: 'D',
      });
      const resolver = rt.createResolver(wt);
      expect(rt.binaryDecode(wt.binaryEncode('A'), resolver)).toBe('A');
      expect(rt.binaryDecode(wt.binaryEncode('B'), resolver)).toBe('D');
    });

    test('invalid default', () => {
      expect(() => {
        new builtins.EnumType({
          name: 'W',
          symbols: ['A', 'B'],
          default: 'D',
        });
      }).toThrow();
    });

    test('clone', () => {
      const t = Type.forSchema({
        type: 'enum',
        name: 'Foo',
        symbols: ['bar', 'baz'],
      });
      expect(t.clone('bar')).toBe('bar');
      expect(t.clone('bar', {})).toBe('bar');
      expect(() => {
        t.clone('BAR');
      }).toThrow();
      expect(() => {
        t.clone(null);
      }).toThrow();
    });

    test('compare buffers', () => {
      const t = Type.forSchema({
        type: 'enum',
        name: 'Foo',
        symbols: ['bar', 'baz'],
      });
      const b1 = t.binaryEncode('bar');
      const b2 = t.binaryEncode('baz');
      expect(t.binaryCompare(b1, b1)).toBe(0);
      expect(t.binaryCompare(b2, b1)).toBe(1);
    });

    test('compare', () => {
      const t = Type.forSchema({
        type: 'enum',
        name: 'Foo',
        symbols: ['b', 'a'],
      });
      expect(t.compare('b', 'a')).toBe(-1);
      expect(t.compare('a', 'a')).toBe(0);
    });
  });

  suite('FixedType', () => {
    const data = [
      {
        name: 'size 1',
        schema: {name: 'Foo', size: 2},
        valid: [Buffer.from([1, 2]), Buffer.from([2, 3])],
        invalid: ['HEY', null, undefined, 0, Buffer.alloc(1), Buffer.alloc(3)],
        check(a, b) {
          expect(Buffer.compare(a, b) === 0).toBeTruthy();
        },
      },
    ];

    const invalidSchemas = [
      {name: 'Foo', size: NaN},
      {name: 'Foo', size: -2},
      {name: 'Foo'},
      {},
    ];

    testType(builtins.FixedType, data, invalidSchemas);

    test('get full name', () => {
      const t = Type.forSchema({
        type: 'fixed',
        size: 2,
        name: 'Id',
        namespace: 'id',
      });
      expect(t.name).toBe('id.Id');
      expect(t.branchName).toBe('id.Id');
    });

    test('get aliases', () => {
      const t = Type.forSchema({
        type: 'fixed',
        size: 3,
        name: 'Id',
      });
      const aliases = t.aliases;
      expect(aliases).toEqual([]);
      aliases.push('ID');
      expect(t.aliases.length).toBe(1);
    });

    test('get size', () => {
      const t = Type.forSchema({type: 'fixed', size: 5, name: 'Id'});
      expect(t.size).toBe(5);
    });

    test('get zero size', () => {
      const t = Type.forSchema({type: 'fixed', size: 0, name: 'Id'});
      expect(t.size).toBe(0);
    });

    test('resolve', () => {
      const t1 = new builtins.FixedType({name: 'Id', size: 4});
      let t2 = new builtins.FixedType({name: 'Id', size: 4});
      expect(() => {
        t2.createResolver(t1);
      }).not.toThrow();
      t2 = new builtins.FixedType({name: 'Id2', size: 4});
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
      t2 = new builtins.FixedType({name: 'Id2', size: 4, aliases: ['Id']});
      expect(() => {
        t2.createResolver(t1);
      }).not.toThrow();
      t2 = new builtins.FixedType({name: 'Id2', size: 5, aliases: ['Id']});
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
    });

    test('clone', () => {
      const t = new builtins.FixedType({name: 'Id', size: 2});
      const s = '\x01\x02';
      const buf = Buffer.from(s);
      let clone;
      clone = t.clone(buf);
      expect(clone).toEqual(buf);
      clone = t.clone(buf, {});
      expect(clone).toEqual(buf);
      clone[0] = 0;
      expect(buf[0]).toBe(1);
      expect(() => {
        t.clone(s);
      }).toThrow();
      expect(() => {
        t.clone(s, {});
      }).toThrow();
      clone = t.clone(buf.toJSON(), {coerceBuffers: true});
      expect(clone).toEqual(buf);
      expect(() => {
        t.clone(1, {coerceBuffers: true});
      }).toThrow();
      expect(() => {
        t.clone(Buffer.from([2]));
      }).toThrow();
    });

    test('jsonDecode', () => {
      const t = new builtins.FixedType({name: 'Id', size: 2});
      const s = '\x01\x02';
      const buf = Buffer.from(s);
      const clone = t.jsonDecode(JSON.parse(JSON.stringify(s)));
      expect(clone).toEqual(buf);
    });

    test('compare buffers', () => {
      const t = Type.forSchema({type: 'fixed', name: 'Id', size: 2});
      const b1 = Buffer.from([1, 2]);
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = Buffer.from([2, 2]);
      expect(t.binaryCompare(b1, b2)).toBe(-1);
    });
  });

  suite('MapType', () => {
    const data = [
      {
        name: 'int',
        schema: {values: 'int'},
        valid: [{one: 1}, {two: 2, o: 0}],
        invalid: [1, {o: null}, [], undefined, {o: 'hi'}, {1: '', 2: 3}, ''],
        check: assert.deepEqual,
      },
      {
        name: 'enum',
        schema: {values: {type: 'enum', name: 'a', symbols: ['A', 'B']}},
        valid: [{a: 'A'}, {a: 'A', b: 'B'}, {}],
        invalid: [{o: 'a'}, {1: 'A', 2: 'b'}, {a: 3}],
        check: assert.deepEqual,
      },
      {
        name: 'array of string',
        schema: {values: {type: 'array', items: 'string'}},
        valid: [{a: []}, {a: ['A'], b: ['B', '']}, {}],
        invalid: [{o: 'a', b: []}, {a: [1, 2]}, {a: {b: ''}}],
        check: assert.deepEqual,
      },
    ];

    const schemas = [{}, {values: ''}, {values: {type: 'array'}}];

    testType(builtins.MapType, data, schemas);

    test('get values type', () => {
      const t = new builtins.MapType({type: 'map', values: 'int'});
      expect(t.valuesType.equals(Type.forSchema('int'))).toBeTruthy();
    });

    test('write int', () => {
      const t = new builtins.MapType({type: 'map', values: 'int'});
      const buf = t.binaryEncode({'\x01': 3, '\x02': 4});
      expect(buf).toEqual(Buffer.from([4, 2, 1, 6, 2, 2, 8, 0]));
    });

    test('read long', () => {
      const t = new builtins.MapType({type: 'map', values: 'long'});
      const buf = Buffer.from([4, 2, 1, 6, 2, 2, 8, 0]);
      expect(t.binaryDecode(buf)).toEqual({'\x01': 3, '\x02': 4});
    });

    test('read with sizes', () => {
      const t = new builtins.MapType({type: 'map', values: 'int'});
      const buf = Buffer.from([1, 6, 2, 97, 2, 0]);
      expect(t.binaryDecode(buf)).toEqual({a: 1});
    });

    test('skip', () => {
      const v1 = Type.forSchema({
        name: 'Foo',
        type: 'record',
        fields: [
          {name: 'map', type: {type: 'map', values: 'int'}},
          {name: 'val', type: 'int'},
        ],
      });
      const v2 = Type.forSchema({
        name: 'Foo',
        type: 'record',
        fields: [{name: 'val', type: 'int'}],
      });
      const b1 = Buffer.from([2, 2, 97, 2, 0, 6]); // Without sizes.
      const b2 = Buffer.from([1, 6, 2, 97, 2, 0, 6]); // With sizes.
      const resolver = v2.createResolver(v1);
      expect(v2.binaryDecode(b1, resolver)).toEqual({val: 3});
      expect(v2.binaryDecode(b2, resolver)).toEqual({val: 3});
    });

    test('resolve int > long', () => {
      const t1 = new builtins.MapType({type: 'map', values: 'int'});
      const t2 = new builtins.MapType({type: 'map', values: 'long'});
      const resolver = t2.createResolver(t1);
      const obj = {one: 1, two: 2};
      const buf = t1.binaryEncode(obj);
      expect(t2.binaryDecode(buf, resolver)).toEqual(obj);
    });

    test('resolve double > double', () => {
      const t = new builtins.MapType({type: 'map', values: 'double'});
      const resolver = t.createResolver(t);
      const obj = {one: 1, two: 2};
      const buf = t.binaryEncode(obj);
      expect(t.binaryDecode(buf, resolver)).toEqual(obj);
    });

    test('resolve invalid', () => {
      const t1 = new builtins.MapType({type: 'map', values: 'int'});
      let t2 = new builtins.MapType({type: 'map', values: 'string'});
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
      t2 = new builtins.ArrayType({type: 'array', items: 'string'});
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
    });

    test('resolve fixed', () => {
      const t1 = Type.forSchema({
        type: 'map',
        values: {name: 'Id', type: 'fixed', size: 2},
      });
      const t2 = Type.forSchema({
        type: 'map',
        values: {
          name: 'Id2',
          aliases: ['Id'],
          type: 'fixed',
          size: 2,
        },
      });
      const resolver = t2.createResolver(t1);
      const obj = {one: Buffer.from([1, 2])};
      const buf = t1.binaryEncode(obj);
      expect(t2.binaryDecode(buf, resolver)).toEqual(obj);
    });

    test('clone', () => {
      const t = new builtins.MapType({type: 'map', values: 'int'});
      const o = {one: 1, two: 2};
      let c;
      c = t.clone(o);
      expect(c).toEqual(o);
      c = t.clone(o, {});
      expect(c).toEqual(o);
      c.one = 3;
      expect(o.one).toBe(1);
      expect(() => {
        t.clone(undefined);
      }).toThrow();
      expect(() => {
        t.clone(undefined, {});
      }).toThrow();
    });

    test('clone coerce buffers', () => {
      const t = new builtins.MapType({type: 'map', values: 'bytes'});
      const o = {one: {type: 'Buffer', data: [1]}};
      expect(() => {
        t.clone(o, {});
      }).toThrow();
      expect(() => {
        t.clone(o);
      }).toThrow();
      const c = t.clone(o, {coerceBuffers: true});
      expect(c).toEqual({one: Buffer.from([1])});
    });

    test('compare buffers', () => {
      const t = new builtins.MapType({type: 'map', values: 'bytes'});
      const b1 = t.binaryEncode({});
      expect(() => {
        t.binaryCompare(b1, b1);
      }).toThrow();
    });

    test('isValid hook', () => {
      const t = new builtins.MapType({type: 'map', values: 'int'});
      const o = {one: 1, two: 'deux', three: null, four: 4};
      const errs = {};
      expect(!t.isValid(o, {errorHook: hook})).toBeTruthy();
      expect(errs).toEqual({two: 'deux', three: null});

      function hook(path, obj, type) {
        expect(type).toBe(t.valuesType);
        expect(path.length).toBe(1);
        errs[path[0]] = obj;
      }
    });

    test('getName', () => {
      const t = new builtins.MapType({type: 'map', values: 'int'});
      expect(t.name).toBe(undefined);
      expect(t.branchName).toBe('map');
    });
  });

  suite('collection limits', () => {
    const limit = /collection item limit exceeded/;
    const defaultLimit = new Tap(new Uint8Array(0)).remainingItems;

    afterEach(() => {
      Type.__setMaxCollectionItems(defaultLimit);
    });

    test('the limit is captured when decoding starts', () => {
      const t = Type.forSchema({type: 'array', items: 'null'});
      const buf = t.binaryEncode([null]);
      const tap = new Tap(buf);
      Type.__setMaxCollectionItems(0);
      expect(t._read(tap)).toEqual([null]);
      tap.resetCollectionLimit();
      expect(tap.remainingItems).toBe(0);
      expect(() => {
        t.binaryDecode(buf);
      }).toThrow(limit);
    });

    test('invalid limits', () => {
      [-1, 1.5, NaN, Infinity, 9007199254740992, '1'].forEach((n) => {
        expect(() => {
          Type.__setMaxCollectionItems(n as number);
        }).toThrow();
      });
    });

    test('zero-byte items across blocks', () => {
      Type.__setMaxCollectionItems(3);
      const t = Type.forSchema({type: 'array', items: 'null'});
      // Two items with a block size of zero, then one more item.
      const buf = Buffer.from([3, 0, 2, 0]);
      expect(t.binaryDecode(buf)).toEqual([null, null, null]);
      Type.__setMaxCollectionItems(2);
      expect(() => {
        t.binaryDecode(buf);
      }).toThrow(limit);
      const records = Type.forSchema({
        type: 'array',
        items: {type: 'record', name: 'Empty', fields: []},
      });
      expect(records.binaryDecode(Buffer.from([4, 0])).length).toBe(2);
      expect(() => {
        records.binaryDecode(buf);
      }).toThrow(limit);
    });

    test('nested collections with a resolver', () => {
      const t = Type.forSchema({
        type: 'map',
        values: {type: 'array', items: 'int'},
      });
      const reader = Type.forSchema({
        type: 'map',
        values: {type: 'array', items: 'long'},
      });
      const resolver = reader.createResolver(t);
      const val = {a: [1], b: [2]};
      const buf = t.binaryEncode(val);
      Type.__setMaxCollectionItems(4);
      expect(reader.binaryDecode(buf, resolver)).toEqual(val);
      Type.__setMaxCollectionItems(3);
      expect(() => {
        reader.binaryDecode(buf, resolver);
      }).toThrow(limit);
    });

    test('map block limit', () => {
      const t = Type.forSchema({type: 'map', values: 'null'});
      Type.__setMaxCollectionItems(0);
      expect(t.binaryDecode(t.binaryEncode({}))).toEqual({});
      const buf = t.binaryEncode({a: null});
      expect(() => {
        t.binaryDecode(buf);
      }).toThrow(limit);
    });

    test('array comparisons count each side across blocks', () => {
      const t = Type.forSchema({type: 'array', items: 'null'});
      const split = Buffer.from([1, 0, 2, 0]);
      const single = t.binaryEncode([null, null]);
      Type.__setMaxCollectionItems(2);
      expect(t.binaryCompare(split, single)).toBe(0);
      expect(t.binaryCompare(single, split)).toBe(0);
      Type.__setMaxCollectionItems(1);
      const one = t.binaryEncode([null]);
      [single, split].forEach((buf) => {
        expect(() => t.binaryCompare(buf, one)).toThrow(limit);
        expect(() => t.binaryCompare(one, buf)).toThrow(limit);
      });
    });

    test('array comparisons reject incomplete block headers', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      for (const prefix of [[], [2, 2]]) {
        const full = Buffer.from([...prefix, 0]);
        for (const suffix of [[], [128], [1], [1, 128]]) {
          const partial = Buffer.from([...prefix, ...suffix]);
          expect(() => t.binaryCompare(partial, full)).toThrow(
            /truncated buffer/
          );
          expect(() => t.binaryCompare(full, partial)).toThrow(
            /truncated buffer/
          );
        }
      }
    });

    test('array comparisons reject negative item lengths', () => {
      const invalid = Buffer.from([4, 1, 0, 0, 0]); // First item has length -1.
      const valid = Buffer.from([4, 0, 0, 0]); // Two empty items.
      for (const items of ['bytes', 'string']) {
        const t = Type.forSchema({type: 'array', items});
        expect(() => t.binaryCompare(invalid, valid)).toThrow(
          /truncated buffer/
        );
        expect(() => t.binaryCompare(valid, invalid)).toThrow(
          /truncated buffer/
        );
        expect(() => t.binaryCompare(invalid, invalid)).toThrow(
          /truncated buffer/
        );
      }
    });

    test('array comparisons stop at the first incomplete item', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      const partial = Buffer.from([6]);
      const full = t.binaryEncode([0, 1, 2]);
      for (const pair of [
        [partial, full],
        [full, partial],
        [partial, partial],
      ]) {
        expect(() => t.binaryCompare(...pair)).toThrow(/truncated buffer/);
      }
    });

    test('partial count and block size', () => {
      Type.__setMaxCollectionItems(1);
      const t = Type.forSchema({type: 'array', items: 'int'});
      expect(t.binaryDecodeAt(Buffer.from([132])).offset).toBe(-1);
      expect(t.binaryDecodeAt(Buffer.from([3])).offset).toBe(-1);
      expect(() => {
        t.binaryDecodeAt(Buffer.from([4]));
      }).toThrow(limit);
    });

    test('sized blocks skip items without visiting them', () => {
      const tap = new Tap(Buffer.from([1, 2, 8, 1, 2, 6, 0]));
      const items = {
        _skip: () => {
          assert.fail('unexpected item skip');
        },
      };
      builtins.ArrayType.prototype._skip.call({itemsType: items}, tap);
      expect(tap.pos).toBe(tap.length);
      expect(tap.remainingItems).toBe(defaultLimit - 2);
    });

    test('zero-byte items across skipped blocks', () => {
      const t = Type.forSchema({type: 'array', items: 'null'});
      const buf = Buffer.from([2, 3, 0, 0]);
      Type.__setMaxCollectionItems(3);
      const tap = new Tap(buf);
      t._skip(tap);
      expect(tap.pos).toBe(buf.length);
      expect(tap.remainingItems).toBe(0);
      Type.__setMaxCollectionItems(2);
      expect(() => {
        t._skip(new Tap(buf));
      }).toThrow(limit);
    });

    test('nested skips count only blocks visited', () => {
      const t = Type.forSchema({
        type: 'array',
        items: {type: 'array', items: 'null'},
      });
      Type.__setMaxCollectionItems(1);
      const tap = new Tap(Buffer.from([1, 4, 4, 0, 0]));
      t._skip(tap);
      expect(tap.remainingItems).toBe(0);
      expect(tap.pos).toBe(tap.length);
      const buf = t.binaryEncode([[null]]);
      expect(() => {
        t._skip(new Tap(buf));
      }).toThrow(limit);
    });

    test('truncated skips stop at the first incomplete item', () => {
      const array = Type.forSchema({type: 'array', items: 'int'});
      const map = Type.forSchema({type: 'map', values: 'int'});
      check(array, [64, 2]);
      check(map, [64]);
      check(map, [64, 0]);

      function check(type, bytes) {
        const tap = new Tap(Buffer.from(bytes));
        type._skip(tap);
        expect(tap.pos).toBe(bytes.length + 1);
      }
    });

    [
      {type: 'array', items: 'int'},
      {type: 'map', values: 'int'},
    ].forEach((schema) => {
      const field = {name: 'keep', type: {type: 'array', items: 'int'}};
      const writer = Type.forSchema({
        type: 'record',
        name: 'R',
        fields: [{name: 'omit', type: schema}, field],
      });
      const reader = Type.forSchema({
        type: 'record',
        name: 'R',
        fields: [field],
      });
      const resolver = reader.createResolver(writer);

      test('resolve skipped ' + schema.type + ' blocks', () => {
        const bytes =
          schema.type === 'array'
            ? [1, 2, 6, 2, 8, 0]
            : [1, 6, 2, 97, 6, 2, 2, 98, 8, 0];
        const buf = Buffer.from(bytes.concat([2, 10, 0]));
        Type.__setMaxCollectionItems(3);
        expect(reader.binaryDecode(buf, resolver).keep).toEqual([5]);
        for (let i = 0; i < buf.length; i++) {
          expect(
            reader.binaryDecodeAt(buf.slice(0, i), 0, resolver).offset
          ).toBe(-1);
        }
        Type.__setMaxCollectionItems(2);
        expect(() => {
          reader.binaryDecode(buf, resolver);
        }).toThrow(limit);
      });

      test('invalid ' + schema.type + ' sizes on reads and skips', () => {
        const type = Type.forSchema(schema);
        const invalid = /invalid collection block size/;
        [[132], [1, 129]].forEach((bytes) => {
          const partial = Buffer.from(bytes);
          expect(type.binaryDecodeAt(partial).offset).toBe(-1);
          expect(reader.binaryDecodeAt(partial, 0, resolver).offset).toBe(-1);
        });
        [-1, Math.pow(2, 53)].forEach((len) => {
          const tap = new Tap(new Uint8Array(16));
          tap.writeLong(-1);
          tap.writeLong(len);
          const buf = tap.arr.slice(0, tap.pos);
          expect(() => type.binaryDecode(buf)).toThrow(invalid);
          expect(() => reader.binaryDecode(buf, resolver)).toThrow(invalid);
          if (schema.type === 'array') {
            expect(() => type.binaryCompare(buf, buf)).toThrow(invalid);
          }
        });
      });
    });

    test('truncated arrays stop on the first incomplete item', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      const buf = Buffer.from([64, 2]);
      expect(() => {
        t.binaryDecode(buf);
      }).toThrow(/truncated buffer/);
      expect(t.binaryDecodeAt(buf).offset).toBe(-1);
      const tap = new Tap(buf);
      expect(t._read(tap).length).toBe(2);
      expect(tap.pos).toBe(buf.length + 1);
    });

    test('truncated map keys and values', () => {
      const t = Type.forSchema({type: 'map', values: 'int'});
      const bufs = [Buffer.from([64]), Buffer.from([64, 0])];
      bufs.forEach((buf) => {
        expect(() => {
          t.binaryDecode(buf);
        }).toThrow(/truncated buffer/);
        const tap = new Tap(buf);
        t._read(tap);
        expect(tap.pos).toBe(buf.length + 1);
      });
    });
  });

  suite('ArrayType', () => {
    const data = [
      {
        name: 'int',
        schema: {items: 'int'},
        valid: [[1, 3, 4], []],
        invalid: [1, {o: null}, undefined, ['a'], [true]],
        check: assert.deepEqual,
      },
    ];

    const schemas = [{}, {items: ''}];

    testType(builtins.ArrayType, data, schemas);

    test('get items type', () => {
      const t = new builtins.ArrayType({type: 'array', items: 'int'});
      expect(t.itemsType.equals(Type.forSchema('int'))).toBeTruthy();
    });

    test('read with sizes', () => {
      const t = new builtins.ArrayType({type: 'array', items: 'int'});
      const buf = Buffer.from([1, 2, 2, 0]);
      expect(t.binaryDecode(buf)).toEqual([1]);
    });

    test('skip', () => {
      const v1 = Type.forSchema({
        name: 'Foo',
        type: 'record',
        fields: [
          {name: 'array', type: {type: 'array', items: 'int'}},
          {name: 'val', type: 'int'},
        ],
      });
      const v2 = Type.forSchema({
        name: 'Foo',
        type: 'record',
        fields: [{name: 'val', type: 'int'}],
      });
      const b1 = Buffer.from([2, 2, 0, 6]); // Without sizes.
      const b2 = Buffer.from([1, 2, 2, 0, 6]); // With sizes.
      const resolver = v2.createResolver(v1);
      expect(v2.binaryDecode(b1, resolver)).toEqual({val: 3});
      expect(v2.binaryDecode(b2, resolver)).toEqual({val: 3});
    });

    test('resolve string items to bytes items', () => {
      const t1 = new builtins.ArrayType({type: 'array', items: 'string'});
      const t2 = new builtins.ArrayType({type: 'array', items: 'bytes'});
      const resolver = t2.createResolver(t1);
      const obj = ['\x01\x02'];
      const buf = t1.binaryEncode(obj);
      expect(t2.binaryDecode(buf, resolver)).toEqual([Buffer.from([1, 2])]);
    });

    test('resolve invalid', () => {
      const t1 = new builtins.ArrayType({type: 'array', items: 'string'});
      let t2 = new builtins.ArrayType({type: 'array', items: 'long'});
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
      t2 = new builtins.MapType({type: 'map', values: 'string'});
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
    });

    test('clone', () => {
      const t = new builtins.ArrayType({type: 'array', items: 'int'});
      const o = [1, 2];
      let c;
      c = t.clone(o);
      expect(c).toEqual(o);
      c = t.clone(o, {});
      expect(c).toEqual(o);
      c.one = 3;
      expect(o[0]).toBe(1);
      expect(() => {
        t.clone({});
      }).toThrow();
      expect(() => {
        t.clone({}, {});
      }).toThrow();
    });

    test('clone coerce buffers', () => {
      const t = Type.forSchema({
        type: 'array',
        items: {type: 'fixed', name: 'Id', size: 2},
      });
      const o = [{type: 'Buffer', data: [1, 2]}];
      expect(() => {
        t.clone(o);
      }).toThrow();
      expect(() => {
        t.clone(o, {});
      }).toThrow();
      const c = t.clone(o, {coerceBuffers: true});
      expect(c).toEqual([Buffer.from([1, 2])]);
    });

    test('compare buffers', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      expect(t.binaryCompare(t.binaryEncode([]), t.binaryEncode([]))).toBe(0);
      expect(t.binaryCompare(t.binaryEncode([1, 2]), t.binaryEncode([]))).toBe(
        1
      );
      expect(
        t.binaryCompare(t.binaryEncode([1]), t.binaryEncode([1, -1]))
      ).toBe(-1);
      expect(t.binaryCompare(t.binaryEncode([1]), t.binaryEncode([2]))).toBe(
        -1
      );
      expect(t.binaryCompare(t.binaryEncode([1, 2]), t.binaryEncode([1]))).toBe(
        1
      );
    });

    test('compare', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      expect(t.compare([], [])).toBe(0);
      expect(t.compare([], [-1])).toBe(-1);
      expect(t.compare([1], [1])).toBe(0);
      expect(t.compare([2], [1, 2])).toBe(1);
    });

    test('isValid hook invalid array', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      let hookCalled = false;
      expect(!t.isValid({}, {errorHook: hook})).toBeTruthy();
      expect(hookCalled).toBeTruthy();

      function hook(path, _obj, type) {
        expect(type).toBe(t);
        expect(path).toEqual([]);
        hookCalled = true;
      }
    });

    test('isValid hook invalid elems', () => {
      const t = Type.forSchema({type: 'array', items: 'int'});
      const paths: unknown[] = [];
      expect(
        !t.isValid([0, 3, 'hi', 5, 'hey'], {errorHook: hook})
      ).toBeTruthy();
      expect(paths).toEqual([['2'], ['4']]);

      function hook(path, obj, type) {
        expect(type).toBe(t.itemsType);
        expect(typeof obj).toBe('string');
        paths.push(path);
      }
    });

    test('isValid hook reentrant', () => {
      const t = new builtins.ArrayType({
        items: new builtins.ArrayType({items: 'int'}),
      });
      const a1 = [
        [1, 3],
        ['a', 2, 'c'],
        [3, 'b'],
      ];
      const a2 = [[1, 3]];
      const paths: unknown[] = [];
      expect(!t.isValid(a1, {errorHook: hook})).toBeTruthy();
      expect(paths).toEqual([
        ['1', '0'],
        ['1', '2'],
        ['2', '1'],
      ]);

      function hook(path, _any, _type, val) {
        paths.push(path);
        expect(val).toBe(a1);
        expect(t.isValid(a2, {errorHook: hook})).toBeTruthy();
      }
    });

    test('round-trip multi-block array', () => {
      const tap = Tap.withCapacity(64);
      tap.writeLong(2);
      tap.writeString('hi');
      tap.writeString('hey');
      tap.writeLong(1);
      tap.writeString('hello');
      tap.writeLong(0);
      const t = new builtins.ArrayType({items: 'string'});
      expect(t.binaryDecode(tap.subarray(0, tap.pos))).toEqual([
        'hi',
        'hey',
        'hello',
      ]);
    });
  });

  suite('RecordType', () => {
    const data = [
      {
        name: 'union field null and string with default',
        schema: {
          type: 'record',
          name: 'a',
          fields: [{name: 'b', type: ['null', 'string'], default: null}],
        },
        valid: [],
        invalid: [],
        check: assert.deepEqual,
      },
    ];

    const schemas = [
      {type: 'record', name: 'a', fields: ['null', 'string']},
      {type: 'record', name: 'a', fields: [{type: ['null', 'string']}]},
      {
        type: 'record',
        name: 'a',
        fields: [{name: 'b', type: ['null', 'string'], default: 'a'}],
      },
      {type: 'record', name: 'a', fields: {type: 'int', name: 'age'}},
    ];

    testType(builtins.RecordType, data, schemas);

    test('duplicate field names', () => {
      expect(() => {
        Type.forSchema({
          type: 'record',
          name: 'Person',
          fields: [
            {name: 'age', type: 'int'},
            {name: 'age', type: 'float'},
          ],
        });
      }).toThrow();
    });

    test('invalid name', () => {
      const schema = {
        name: 'foo-bar.Bar',
        type: 'record',
        fields: [{name: 'id', type: 'int'}],
      };
      expect(() => {
        Type.forSchema(schema);
      }).toThrow(/invalid name/);
    });

    test('reserved name', () => {
      const schema = {
        name: 'case',
        type: 'record',
        fields: [{name: 'id', type: 'int'}],
      };
      const Case = Type.forSchema(schema).recordConstructor;
      const c = new Case(123);
      expect(c.id).toBe(123);
    });

    test('default constructor', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int', default: 25}],
      });
      const Person = type.recordConstructor;
      const p = new Person();
      expect(p.age).toBe(25);
      expect(p.constructor).toBe(Person);
    });

    test('wrap values', () => {
      const type = Type.forSchema({
        namespace: 'id',
        type: 'record',
        name: 'Id',
        fields: [{name: 'n', type: 'int'}],
      });
      const Id = type.recordConstructor;
      const id = new Id(12);
      const wrappedId = {'id.Id': id};
      expect(type.wrap(id)).toEqual(wrappedId);
      expect(id.wrap).toBe(undefined);
    });

    test('default check & write', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int', default: 25},
          {name: 'name', type: 'string', default: '\x01'},
        ],
      });
      expect(type.binaryEncode({})).toEqual(Buffer.from([50, 2, 1]));
    });

    test('fixed string default', () => {
      const s = '\x01\x04';
      const b = Buffer.from(s);
      const type = Type.forSchema({
        type: 'record',
        name: 'Object',
        fields: [
          {
            name: 'id',
            type: {type: 'fixed', size: 2, name: 'Id'},
            default: s,
          },
        ],
      });
      const obj = new type.recordConstructor();
      expect(obj.id).toEqual(Buffer.from([1, 4]));
      expect(type.binaryEncode({})).toEqual(b);
    });

    test('fixed buffer invalid default', () => {
      expect(() => {
        Type.forSchema({
          type: 'record',
          name: 'Object',
          fields: [
            {
              name: 'id',
              type: {type: 'fixed', size: 2, name: 'Id'},
              default: Buffer.from([0]),
            },
          ],
        });
      }).toThrow();
    });

    test('union invalid default', () => {
      expect(() => {
        Type.forSchema({
          type: 'record',
          name: 'Person',
          fields: [{name: 'name', type: ['null', 'string'], default: ''}],
        });
      }).toThrow(/incompatible.*first branch/);
    });

    test('record default', () => {
      const d = {street: null, zip: 123};
      const schema = {
        name: 'Person',
        type: 'record',
        fields: [
          {
            name: 'address',
            type: {
              name: 'Address',
              type: 'record',
              fields: [
                {name: 'street', type: ['null', 'string']},
                {name: 'zip', type: ['int', 'string']},
              ],
            },
            default: d,
          },
        ],
      };
      let Person, person;
      // Wrapped
      Person = Type.forSchema(schema, {
        wrapUnions: true,
      }).recordConstructor;
      person = new Person();
      expect(person.address).toEqual({street: null, zip: {int: 123}});
      // Unwrapped.
      Person = Type.forSchema(schema).recordConstructor;
      person = new Person();
      expect(person.address).toEqual({street: null, zip: 123});
    });

    test('record keyword field name', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'null', type: 'int'}],
      });
      const Person = type.recordConstructor;
      expect(new Person(2)).toEqual({null: 2});
    });

    test('record isValid', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int'}],
      });
      const Person = type.recordConstructor;
      expect(type.isValid(new Person(20))).toBeTruthy();
      expect(!type.isValid(new Person())).toBeTruthy();
      expect(!type.isValid(new Person('a'))).toBeTruthy();
    });

    test('record toBuffer', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int'}],
      });
      const Person = type.recordConstructor;
      expect(type.binaryEncode(new Person(48))).toEqual(Buffer.from([96]));
      expect(() => {
        type.binaryEncode(new Person());
      }).toThrow();
    });

    test('record compare', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'data', type: {type: 'map', values: 'int'}, order: 'ignore'},
          {name: 'age', type: 'int'},
        ],
      });
      const P = type.recordConstructor;
      const p1 = new P({}, 1);
      const p2 = new P({}, 2);
      expect(type.compare(p1, p2)).toBe(-1);
      expect(type.compare(p2, p2)).toBe(0);
      expect(type.compare(p2, p1)).toBe(1);
    });

    test('Record type', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int'}],
      });
      const Person = type.recordConstructor;
      expect(Object.getOwnPropertyNames(Person.prototype)).toEqual([
        'constructor',
      ]);
    });

    test('mutable defaults', () => {
      const Person = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {
            name: 'friends',
            type: {type: 'array', items: 'string'},
            default: [],
          },
        ],
      }).recordConstructor;
      const p1 = new Person(undefined);
      expect(p1.friends).toEqual([]);
      p1.friends.push('ann');
      const p2 = new Person(undefined);
      expect(p2.friends).toEqual([]);
    });

    test('resolve alias', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'name', type: 'string'}],
      });
      const p = v1.random();
      const buf = v1.binaryEncode(p);
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Human',
        aliases: ['Person'],
        fields: [{name: 'name', type: 'string'}],
      });
      const resolver = v2.createResolver(v1);
      expect(v2.binaryDecode(buf, resolver)).toEqual(p);
      const v3 = Type.forSchema({
        type: 'record',
        name: 'Human',
        fields: [{name: 'name', type: 'string'}],
      });
      expect(() => {
        v3.createResolver(v1);
      }).toThrow();
    });

    test('resolve alias with namespace', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        namespace: 'earth',
        fields: [{name: 'name', type: 'string'}],
      });
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Human',
        aliases: ['Person'],
        fields: [{name: 'name', type: 'string'}],
      });
      expect(() => {
        v2.createResolver(v1);
      }).toThrow();
      const v3 = Type.forSchema({
        type: 'record',
        name: 'Human',
        aliases: ['earth.Person'],
        fields: [{name: 'name', type: 'string'}],
      });
      expect(() => {
        v3.createResolver(v1);
      }).not.toThrow();
    });

    test('resolve skip field', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string'},
        ],
      });
      const p = {age: 25, name: 'Ann'};
      const buf = v1.binaryEncode(p);
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'name', type: 'string'}],
      });
      const resolver = v2.createResolver(v1);
      expect(v2.binaryDecode(buf, resolver)).toEqual({name: 'Ann'});
    });

    test('resolve new field', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'name', type: 'string'}],
      });
      const p = {name: 'Ann'};
      const buf = v1.binaryEncode(p);
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int', default: 25},
          {name: 'name', type: 'string'},
        ],
      });
      const resolver = v2.createResolver(v1);
      expect(v2.binaryDecode(buf, resolver)).toEqual({name: 'Ann', age: 25});
    });

    test('resolve field with javascript keyword as name', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'void', type: 'string'}],
      });
      const p = {void: 'Ann'};
      const buf = v1.binaryEncode(p);
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'void', type: 'string'}],
      });
      const resolver = v2.createResolver(v1);
      expect(v2.binaryDecode(buf, resolver)).toEqual({void: 'Ann'});
    });

    test('resolve new field no default', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'name', type: 'string'}],
      });
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string'},
        ],
      });
      expect(() => {
        v2.createResolver(v1);
      }).toThrow();
    });

    test('resolve from recursive schema', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'friends', type: {type: 'array', items: 'Person'}}],
      });
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int', default: -1}],
      });
      const resolver = v2.createResolver(v1);
      const p1 = {friends: [{friends: []}]};
      const p2 = v2.binaryDecode(v1.binaryEncode(p1), resolver);
      expect(p2).toEqual({age: -1});
    });

    test('resolve to recursive schema', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int', default: -1}],
      });
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {
            name: 'friends',
            type: {type: 'array', items: 'Person'},
            default: [],
          },
        ],
      });
      const resolver = v2.createResolver(v1);
      const p1 = {age: 25};
      const p2 = v2.binaryDecode(v1.binaryEncode(p1), resolver);
      expect(p2).toEqual({friends: []});
    });

    test('resolve from both recursive schema', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'friends', type: {type: 'array', items: 'Person'}},
          {name: 'age', type: 'int'},
        ],
      });
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'friends', type: {type: 'array', items: 'Person'}}],
      });
      const resolver = v2.createResolver(v1);
      const p1 = {friends: [{age: 1, friends: []}], age: 10};
      const p2 = v2.binaryDecode(v1.binaryEncode(p1), resolver);
      expect(p2).toEqual({friends: [{friends: []}]});
    });

    test('resolve multiple matching aliases', () => {
      const v1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'phone', type: 'string'},
          {name: 'number', type: 'string'},
        ],
      });
      const v2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'number', type: 'string', aliases: ['phone']}],
      });
      expect(() => {
        v2.createResolver(v1);
      }).toThrow();
    });

    test('resolve consolidated reads same type', () => {
      const t1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'phone', type: 'int'}],
      });
      const t2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'number1', type: 'int', aliases: ['phone']},
          {name: 'number2', type: 'int', aliases: ['phone']},
          {name: 'phone', type: 'int'},
        ],
      });
      const rsv = t2.createResolver(t1);
      const buf = t1.binaryEncode({phone: 123});
      expect(t2.binaryDecode(buf, rsv)).toEqual({
        number1: 123,
        number2: 123,
        phone: 123,
      });
    });

    test('resolve consolidated reads different types', () => {
      const t1 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'phone', type: 'int'}],
      });
      const t2 = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'phoneLong', type: 'long', aliases: ['phone']},
          {name: 'phoneDouble', type: 'double', aliases: ['phone']},
          {name: 'phone', type: 'int'},
        ],
      });
      const rsv = t2.createResolver(t1);
      const buf = t1.binaryEncode({phone: 123});
      expect(t2.binaryDecode(buf, rsv)).toEqual({
        phoneLong: 123,
        phoneDouble: 123,
        phone: 123,
      });
    });

    test('getName', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        doc: 'Hi!',
        namespace: 'earth',
        aliases: ['Human'],
        fields: [
          {name: 'friends', type: {type: 'array', items: 'string'}},
          {name: 'age', aliases: ['years'], type: {type: 'int'}},
        ],
      });
      expect(t.name).toBe('earth.Person');
      expect(t.branchName).toBe('earth.Person');
      expect(t.typeName).toBe('record');
    });

    test('getSchema', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        doc: 'Hi!',
        namespace: 'earth',
        aliases: ['Human'],
        foo: 'bar',
        fields: [
          {name: 'friends', type: {type: 'array', items: 'string'}},
          {
            name: 'age',
            aliases: ['years'],
            type: {type: 'int'},
            default: 0,
            order: 'descending',
          },
        ],
      });
      const schemaStr =
        '{"name":"earth.Person","type":"record","fields":[{"name":"friends"' +
        ',"type":{"type":"array","items":"string"}},{"name":"age","type":"int"}]}';
      expect(JSON.stringify(t.schema())).toBe(schemaStr);
      expect(t.schema()).toEqual(JSON.parse(schemaStr));
      expect(t.schema({exportAttrs: true})).toEqual({
        type: 'record',
        name: 'earth.Person',
        aliases: ['earth.Human'],
        doc: 'Hi!',
        fields: [
          {name: 'friends', type: {type: 'array', items: 'string'}},
          {
            name: 'age',
            aliases: ['years'],
            type: 'int',
            default: 0,
            order: 'descending',
          },
        ],
      });
      expect(t.schema({noDeref: true})).toBe('earth.Person');
    });

    test('getSchema recursive schema', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        namespace: 'earth',
        fields: [{name: 'friends', type: {type: 'array', items: 'Person'}}],
      });
      expect(JSON.stringify(t.schema())).toBe(
        '{"name":"earth.Person","type":"record","fields":[{"name":"friends"' +
          ',"type":{"type":"array","items":"earth.Person"}}]}'
      );
      expect(JSON.stringify(t.schema({noDeref: true}))).toBe('"earth.Person"');
    });

    test('jsonDecode', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string', default: 'UNKNOWN'},
        ],
      });
      expect(t.jsonDecode(JSON.parse('{"age": 23}'))).toEqual({
        age: 23,
        name: 'UNKNOWN',
      });
      expect(() => {
        t.jsonDecode(JSON.parse('{}'));
      }).toThrow();
    });

    test('toString record', () => {
      const T = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'pwd', type: 'bytes'}],
      }).recordConstructor;
      const r = new T(Buffer.from([1, 2]));
      expect(r.toString()).toBe('[object Object]');
    });

    test('clone', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string'},
        ],
      });
      const Person = t.recordConstructor;
      const o = {age: 25, name: 'Ann'};
      let c;
      c = t.clone(o);
      expect(c).toEqual(o);
      c = t.clone(o, {});
      expect(c).toEqual(o);
      expect(c instanceof Person).toBeTruthy();
      c.age = 26;
      expect(o.age).toBe(25);
      expect(t.clone(c)).toEqual(c);
    });

    test('clone field default', () => {
      const t = Type.forSchema(
        {
          type: 'record',
          name: 'Person',
          fields: [
            {name: 'id', type: 'int'},
            {name: 'name', type: 'string', default: 'UNKNOWN'},
            {name: 'age', type: ['null', 'int'], default: null},
          ],
        },
        {wrapUnions: true}
      );
      expect(t.clone({id: 1, name: 'Ann'})).toEqual({
        id: 1,
        name: 'Ann',
        age: null,
      });
      expect(t.clone({id: 1, name: 'Ann', age: {int: 21}})).toEqual({
        id: 1,
        name: 'Ann',
        age: {int: 21},
      });
      expect(t.clone({id: 1, name: 'Ann', age: {int: 21}}, {})).toEqual({
        id: 1,
        name: 'Ann',
        age: {int: 21},
      });
      expect(
        t.clone({id: 1, name: 'Ann', age: 21}, {wrapUnions: true})
      ).toEqual({id: 1, name: 'Ann', age: {int: 21}});
      expect(() => {
        t.clone({});
      }).toThrow();
    });

    test('clone field hook', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string'},
        ],
      });
      const o = {name: 'Ann', age: 25};
      const c = t.clone(o, {
        fieldHook(f, o, r) {
          expect(r).toBe(t);
          return f.type instanceof builtins.StringType ? o.toUpperCase() : o;
        },
      });
      expect(c).toEqual({name: 'ANN', age: 25});
    });

    test('clone missing fields', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'id', type: 'int'},
          {name: 'name', type: ['null', 'string']},
          {name: 'age', type: ['null', 'int'], default: null},
        ],
      });
      expect(() => {
        t.clone({id: 1});
      }).toThrow(/invalid/);
      expect(t.clone({id: 1}, {skipMissingFields: true})).toEqual({
        id: 1,
        name: undefined,
        age: null,
      });
    });

    test('unwrapped union field default', () => {
      expect(() => {
        Type.forSchema(
          {
            type: 'record',
            name: 'Person',
            fields: [{name: 'name', type: ['null', 'string'], default: 'Bob'}],
          },
          {wrapUnions: false}
        );
      }).toThrow();
      const schema = {
        type: 'record',
        name: 'Person',
        fields: [{name: 'name', type: ['string', 'null'], default: 'Bob'}],
      };
      const t = Type.forSchema(schema, {wrapUnions: false});
      const o = {name: 'Ann'};
      expect(t.clone(o)).toEqual(o);
      expect(t.clone({})).toEqual({name: 'Bob'});
      expect(JSON.stringify(t.jsonEncode({}))).toEqual(
        '{"name":{"string":"Bob"}}'
      );
      expect(t.schema({exportAttrs: true})).toEqual(schema);
    });

    test('wrapped union field default', () => {
      expect(() => {
        Type.forSchema(
          {
            type: 'record',
            name: 'Person',
            fields: [{name: 'name', type: ['null', 'string'], default: 'Bob'}],
          },
          {wrapUnions: true}
        );
      }).toThrow();
      const schema = {
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'name', type: ['string', 'null'], default: 'Bob', doc: ''},
        ],
      };
      const t = Type.forSchema(schema, {wrapUnions: true});
      const o = {name: {string: 'Ann'}};
      expect(t.clone(o)).toEqual(o);
      expect(t.clone({})).toEqual({name: {string: 'Bob'}});
      expect(t.schema({exportAttrs: true})).toEqual(schema);
    });

    test('get full name & aliases', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        namespace: 'a',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string'},
        ],
      });
      expect(t.name).toBe('a.Person');
      expect(t.aliases).toEqual([]);
    });

    test('field getters', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        namespace: 'a',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: 'string', aliases: ['word'], namespace: 'b'},
        ],
      });
      expect(t.field('age').name).toBe('age');
      expect(t.field('foo')).toBe(undefined);
      const fields = t.fields;
      expect(fields[0].aliases).toEqual([]);
      expect(fields[1].aliases).toEqual(['word']);
      expect(fields[1].name).toBe('name'); // Namespaces are ignored.
      expect(fields[1].type.equals(Type.forSchema('string'))).toBeTruthy();
    });

    test('field order', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'age', type: 'int'}],
      });
      const field = t.fields[0];
      expect(field.order).toBe('ascending'); // Default.
      expect(field.order).toBe('ascending'); // Default.
    });

    test('compare buffers default order', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'long'},
          {name: 'name', type: 'string'},
          {name: 'weight', type: 'float'},
        ],
      });
      const b1 = t.binaryEncode({age: 20, name: 'Ann', weight: 0.5});
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode({age: 20, name: 'Bob', weight: 0});
      expect(t.binaryCompare(b1, b2)).toBe(-1);
      const b3 = t.binaryEncode({age: 19, name: 'Carrie', weight: 0});
      expect(t.binaryCompare(b1, b3)).toBe(1);
    });

    test('compare buffers custom order', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'meta', type: {type: 'map', values: 'int'}, order: 'ignore'},
          {name: 'name', type: 'string', order: 'descending'},
        ],
      });
      const b1 = t.binaryEncode({meta: {}, name: 'Ann'});
      expect(t.binaryCompare(b1, b1)).toBe(0);
      const b2 = t.binaryEncode({meta: {foo: 1}, name: 'Bob'});
      expect(t.binaryCompare(b1, b2)).toBe(1);
      const b3 = t.binaryEncode({meta: {foo: 0}, name: 'Alex'});
      expect(t.binaryCompare(b1, b3)).toBe(-1);
    });

    test('compare buffers invalid order', () => {
      expect(() => {
        Type.forSchema({
          type: 'record',
          name: 'Person',
          fields: [{name: 'age', type: 'int', order: 'up'}],
        });
      }).toThrow();
    });

    test('error type', () => {
      const t = Type.forSchema({
        type: 'error',
        name: 'Ouch',
        fields: [{name: 'name', type: 'string'}],
      });
      const E = t.recordConstructor;
      const err = new E('MyError');
      expect(err instanceof Error).toBeTruthy();
    });

    test('error stack field not overwritten', () => {
      const t = Type.forSchema(
        {
          type: 'error',
          name: 'Ouch',
          fields: [
            {name: 'name', type: 'string'},
            {name: 'stack', type: 'string'},
          ],
        },
        {errorStackTraces: true}
      );
      const E = t.recordConstructor;
      const err = new E('MyError', 'my amazing stack');
      expect(err instanceof Error).toBeTruthy();
      expect(err.stack === 'my amazing stack').toBeTruthy();
    });

    test('error stack trace', () => {
      const t = Type.forSchema(
        {
          type: 'error',
          name: 'Ouch',
          fields: [
            {name: 'name', type: 'string'},
            {name: 'stack', type: 'string'},
          ],
        },
        {errorStackTraces: true}
      );
      const E = t.recordConstructor;
      const err = new E('MyError');
      expect(err instanceof Error).toBeTruthy();
      if (supportsErrorStacks()) {
        expect(typeof err.stack === 'string').toBeTruthy();
      }
    });

    test('no stack trace by default', () => {
      const t = Type.forSchema({
        type: 'error',
        name: 'Ouch',
        fields: [{name: 'name', type: 'string'}],
      });
      const E = t.recordConstructor;
      const err = new E('MyError');
      expect(err instanceof Error).toBeTruthy();
      expect(err.stack === undefined).toBeTruthy();
    });

    test('no stack when no matching field', () => {
      const t = Type.forSchema(
        {
          type: 'error',
          name: 'Ouch',
          fields: [{name: 'name', type: 'string'}],
        },
        {errorStackTraces: true}
      );
      const E = t.recordConstructor;
      const err = new E('MyError');
      expect(err instanceof Error).toBeTruthy();
      expect(err.stack === undefined).toBeTruthy();
    });

    test('no stack when non-string stack field', () => {
      const t = Type.forSchema(
        {
          type: 'error',
          name: 'Ouch',
          fields: [
            {name: 'name', type: 'string'},
            {name: 'stack', type: 'boolean'},
          ],
        },
        {errorStackTraces: true}
      );
      const E = t.recordConstructor;
      const err = new E('MyError');
      expect(err instanceof Error).toBeTruthy();
      expect(err.stack === undefined).toBeTruthy();
    });

    test('anonymous error type', () => {
      expect(() => {
        Type.forSchema({
          type: 'error',
          fields: [{name: 'name', type: 'string'}],
        });
      }).not.toThrow();
    });

    test('resolve error type', () => {
      const t1 = Type.forSchema({
        type: 'error',
        name: 'Ouch',
        fields: [{name: 'name', type: 'string'}],
      });
      const t2 = Type.forSchema({
        type: 'error',
        name: 'OuchAgain',
        aliases: ['Ouch'],
        fields: [{name: 'code', type: 'int', default: -1}],
      });
      const res = t2.createResolver(t1);
      const err1 = t1.random();
      const err2 = t2.binaryDecode(t1.binaryEncode(err1), res);
      expect(err2).toEqual({code: -1});
    });

    test('isValid hook', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'names', type: {type: 'array', items: 'string'}},
        ],
      });
      let hasErr = false;
      try {
        expect(
          !t.isValid({age: 23, names: ['ann', null]}, {errorHook: hook})
        ).toBeTruthy();
      } catch {
        hasErr = true;
      }
      expect(hasErr).toBeTruthy();
      hasErr = false;
      try {
        // Again to make sure `PATH` was correctly reset.
        expect(
          !t.isValid({age: 23, names: ['ann', null]}, {errorHook: hook})
        ).toBeTruthy();
      } catch {
        hasErr = true;
      }
      expect(hasErr).toBeTruthy();

      function hook(path, _obj, type) {
        expect(type).toBe(t.fields[1].type.itemsType);
        expect(path).toEqual(['names', '1']);
        throw new Error();
      }
    });

    test('isValid empty record', () => {
      const t = Type.forSchema({type: 'record', name: 'Person', fields: []});
      expect(t.isValid({})).toBeTruthy();
    });

    test('isValid no undeclared fields', () => {
      const t = Type.forSchema({
        type: 'record',
        fields: [{name: 'foo', type: 'int'}],
      });
      const obj = {foo: 1, bar: 'bar'};
      expect(t.isValid(obj)).toBeTruthy();
      expect(!t.isValid(obj, {noUndeclaredFields: true})).toBeTruthy();
      expect(t.isValid({foo: 23}, {noUndeclaredFields: true})).toBeTruthy();
    });

    test('qualified name namespacing', () => {
      const t = Type.forSchema(
        {
          type: 'record',
          name: '.Foo',
          fields: [
            {name: 'id', type: {type: 'record', name: 'Bar', fields: []}},
          ],
        },
        {namespace: 'bar'}
      );
      expect(t.field('id').type.name).toBe('Bar');
    });

    test('records have no convenience methods', () => {
      const t = Type.forSchema({
        type: 'record',
        name: 'Foo',
        fields: [{name: 'id', type: 'string'}],
      });
      const Foo = t.recordConstructor;
      expect(Foo.type).toBe(undefined);
      const v = t.clone({id: 'abc'});
      expect(v.binaryEncode).toBe(undefined);
    });
  });

  suite('AbstractLongType', () => {
    const fastLongType = new builtins.LongType();

    suite('unpacked', () => {
      const slowLongType = builtins.LongType.__with({
        fromBuffer(buf) {
          const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
          const neg = buf[7] >> 7;
          if (neg) {
            // Negative number.
            invert(buf);
          }
          let n = dv.getInt32(0, true) + Math.pow(2, 32) * dv.getInt32(4, true);
          if (neg) {
            invert(buf);
            n = -n - 1;
          }
          return n;
        },
        toBuffer(n) {
          const buf = new Uint8Array(8);
          const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
          const neg = n < 0;
          if (neg) {
            invert(buf);
            n = -n - 1;
          }
          dv.setInt32(0, n | 0, true);
          const h = (n / Math.pow(2, 32)) | 0;
          dv.setInt32(4, h || (n >= 0 ? 0 : -1), true);
          if (neg) {
            invert(buf);
          }
          return buf;
        },
        isValid(n) {
          return typeof n == 'number' && n % 1 === 0;
        },
        fromJSON(n) {
          return n;
        },
        toJSON(n) {
          return n;
        },
        compare(n1, n2) {
          return n1 === n2 ? 0 : n1 < n2 ? -1 : 1;
        },
      });

      test('schema', () => {
        expect(slowLongType.schema()).toBe('long');
      });

      test('encode', () => {
        [123, -1, 321414, 900719925474090].forEach((n) => {
          expect(slowLongType.binaryEncode(n)).toEqual(
            fastLongType.binaryEncode(n)
          );
        });
      });

      test('decode', () => {
        [123, -1, 321414, 900719925474090].forEach((n) => {
          const buf = fastLongType.binaryEncode(n);
          expect(slowLongType.binaryDecode(buf)).toEqual(n);
        });
      });

      test('clone', () => {
        expect(slowLongType.clone(123)).toBe(123);
        expect(slowLongType.clone(123, {})).toBe(123);
        expect(slowLongType.jsonDecode(JSON.parse('-1'))).toBe(-1);
        expect(JSON.stringify(slowLongType.jsonEncode(-1))).toBe('-1');
      });

      test('random', () => {
        expect(slowLongType.isValid(slowLongType.random())).toBeTruthy();
      });

      test('isValid hook', () => {
        const s = 'hi';
        const errs: unknown[] = [];
        expect(!slowLongType.isValid(s, {errorHook: hook})).toBeTruthy();
        expect(errs).toEqual([s]);
        expect(() => {
          slowLongType.binaryEncode(s);
        }).toThrow();

        function hook(path, obj, type) {
          expect(type).toBe(slowLongType);
          expect(path.length).toBe(0);
          errs.push(obj);
        }
      });

      test('resolve between long', () => {
        const b = fastLongType.binaryEncode(123);
        const fastToSlow = slowLongType.createResolver(fastLongType);
        expect(slowLongType.binaryDecode(b, fastToSlow)).toBe(123);
        const slowToFast = fastLongType.createResolver(slowLongType);
        expect(fastLongType.binaryDecode(b, slowToFast)).toBe(123);
      });

      test('resolve from int', () => {
        const intType = Type.forSchema('int');
        const b = intType.binaryEncode(123);
        const r = slowLongType.createResolver(intType);
        expect(slowLongType.binaryDecode(b, r)).toBe(123);
      });

      test('resolve to double and float', () => {
        const b = slowLongType.binaryEncode(123);
        const floatType = Type.forSchema('float');
        const doubleType = Type.forSchema('double');
        expect(
          floatType.binaryDecode(b, floatType.createResolver(slowLongType))
        ).toBe(123);
        expect(
          doubleType.binaryDecode(b, doubleType.createResolver(slowLongType))
        ).toBe(123);
      });
    });

    suite('packed', () => {
      const slowLongType = builtins.LongType.__with(
        {
          fromBuffer(buf) {
            const tap = Tap.fromBuffer(buf);
            return tap.readLong();
          },
          toBuffer(n) {
            const buf = Buffer.alloc(10);
            const tap = Tap.fromBuffer(buf);
            tap.writeLong(n);
            return buf.subarray(0, tap.pos);
          },
          fromJSON(n) {
            return n;
          },
          toJSON(n) {
            return n;
          },
          isValid(n) {
            return typeof n == 'number' && n % 1 === 0;
          },
          compare(n1, n2) {
            return n1 === n2 ? 0 : n1 < n2 ? -1 : 1;
          },
        },
        true
      );

      test('encode', () => {
        [123, -1, 321414, 900719925474090].forEach((n) => {
          expect(slowLongType.binaryEncode(n)).toEqual(
            fastLongType.binaryEncode(n)
          );
        });
      });

      test('decode', () => {
        [123, -1, 321414, 900719925474090].forEach((n) => {
          const buf = fastLongType.binaryEncode(n);
          expect(slowLongType.binaryDecode(buf)).toEqual(n);
        });
      });

      test('clone', () => {
        expect(slowLongType.clone(123)).toBe(123);
        expect(slowLongType.jsonDecode(JSON.parse('-1'))).toBe(-1);
        expect(JSON.stringify(slowLongType.jsonEncode(-1))).toBe('-1');
      });

      test('random', () => {
        expect(slowLongType.isValid(slowLongType.random())).toBeTruthy();
      });

      test('evolution to/from', () => {
        const t1 = Type.forSchema(
          {
            type: 'record',
            name: 'Foo',
            fields: [{name: 'foo', type: 'long'}],
          },
          {registry: {long: slowLongType}}
        );
        const t2 = Type.forSchema(
          {
            type: 'record',
            name: 'Foo',
            fields: [{name: 'bar', aliases: ['foo'], type: 'long'}],
          },
          {registry: {long: slowLongType}}
        );
        const rsv = t2.createResolver(t1);
        const buf = t1.binaryEncode({foo: 2});
        expect(t2.binaryDecode(buf, rsv)).toEqual({bar: 2});
      });
    });

    test('within unwrapped union', () => {
      const longType = builtins.LongType.__with(
        {
          fromBuffer(buf) {
            return {value: buf};
          },
          toBuffer(obj) {
            return obj.value;
          },
          fromJSON() {
            throw new Error();
          },
          toJSON() {
            throw new Error();
          },
          isValid(obj) {
            return obj && Buffer.isBuffer(obj.value);
          },
          compare() {
            throw new Error();
          },
        },
        true
      );
      const t = Type.forSchema(['null', 'long'], {registry: {long: longType}});
      const v = {value: Buffer.from([4])}; // Long encoding of 2.

      expect(t.isValid(null)).toBeTruthy();
      expect(t.isValid(v)).toBeTruthy();
      expect(t.binaryDecode(t.binaryEncode(v))).toEqual(v);
    });

    test('incomplete buffer', () => {
      // Check that `fromBuffer` doesn't get called.
      const slowLongType = builtins.LongType.__with({
        fromBuffer() {
          throw new Error('no');
        },
        toBuffer: null,
        fromJSON: null,
        toJSON: null,
        isValid: null,
        compare: null,
      });
      const buf = fastLongType.binaryEncode(12314);
      expect(slowLongType.binaryDecodeAt(buf.subarray(0, 1))).toEqual({
        value: undefined,
        offset: -1,
      });
    });
  });

  suite('LogicalType', () => {
    class DateType extends LogicalType {
      constructor(schema, opts) {
        super(schema, opts);
        if (!sut.RealType.isType(this.underlyingType, 'long', 'string')) {
          throw new Error('invalid underlying date type');
        }
      }

      _fromValue(val) {
        return new Date(val);
      }

      _toValue(date) {
        if (!(date instanceof Date)) {
          return undefined;
        }
        if (this.underlyingType.typeName === 'long') {
          return +date;
        }
        // String.
        return '' + date;
      }

      _resolve(type) {
        if (sut.RealType.isType(type, 'long', 'string')) {
          return this._fromValue;
        }
        return undefined;
      }
    }

    class AgeType extends LogicalType {
      _fromValue(val) {
        return val;
      }

      _toValue(any) {
        if (typeof any == 'number' && any >= 0) {
          return any;
        }
        return undefined;
      }

      _resolve(type) {
        if (sut.RealType.isType(type, 'logical:age')) {
          return this._fromValue;
        }
        return undefined;
      }
    }

    const logicalTypes = {age: AgeType, date: DateType};

    test('valid type', () => {
      const t = Type.forSchema(
        {
          type: 'long',
          logicalType: 'date',
        },
        {logicalTypes}
      );
      expect(t instanceof DateType).toBeTruthy();
      expect(/<(Date|Logical)Type {.+}>/.test(t.inspect())).toBeTruthy(); // IE.
      expect(t.underlyingType instanceof builtins.LongType).toBeTruthy();
      expect(t.isValid(t.random())).toBeTruthy();
      const d = new Date(123);
      expect(JSON.stringify(t.jsonEncode(d))).toBe('123');
      expect(t.wrap(d)).toEqual({long: d});
      expect(t.name).toBe(undefined);
      expect(t.branchName).toBe('long');
      expect(t.typeName).toBe('logical:date');
      expect(t.jsonDecode(JSON.parse('123'))).toEqual(d);
      expect(t.clone(d)).toEqual(d);
      expect(t.compare(d, d)).toBe(0);
      expect(t.schema()).toBe('long');
    });

    test('invalid type', () => {
      const schema = {
        type: 'int',
        logicalType: 'date',
      };
      let t;
      t = Type.forSchema(schema); // Missing.
      expect(t instanceof builtins.IntType).toBeTruthy();
      t = Type.forSchema(schema, {logicalTypes}); // Invalid.
      expect(t instanceof builtins.IntType).toBeTruthy();
      expect(() => {
        Type.forSchema(schema, {
          logicalTypes,
          assertLogicalTypes: true,
        });
      }).toThrow();
    });

    test('missing type', () => {
      const t = Type.forSchema(
        {
          type: 'long',
          logicalType: 'date',
        },
        {logicalTypes: {}}
      );
      expect(t.typeName, 'long').toBeTruthy();
    });

    test('nested types', () => {
      const schema = {
        name: 'Person',
        type: 'record',
        fields: [
          {name: 'age', type: {type: 'int', logicalType: 'age'}},
          {name: 'time', type: {type: 'long', logicalType: 'date'}},
        ],
      };
      const base = Type.forSchema(schema);
      const derived = Type.forSchema(schema, {logicalTypes});
      const fields = derived.fields;
      const ageType = fields[0].type;
      ageType.constructor = undefined; // Mimic missing constructor name.
      expect(ageType instanceof AgeType).toBeTruthy();
      expect(ageType.inspect()).toBe(
        '<LogicalType {"type":"int","logicalType":"age"}>'
      );
      expect(fields[1].type instanceof DateType).toBeTruthy();
      const date = new Date(Date.now());
      const buf = base.binaryEncode({age: 12, time: +date});
      const person = derived.binaryDecode(buf);
      expect(person.age).toEqual(12);
      expect(person.time).toEqual(date);

      const invalid = {age: -1, time: date};
      expect(() => {
        derived.binaryEncode(invalid);
      }).toThrow();
      let hasError = false;
      derived.isValid(invalid, {
        errorHook(path, any, type) {
          hasError = true;
          expect(path).toEqual(['age']);
          expect(any).toBe(-1);
          expect(type instanceof AgeType).toBeTruthy();
        },
      });
      expect(hasError).toBeTruthy();
    });

    test('recursive', () => {
      class Person {
        constructor(readonly friends: Person[] = []) {}
      }

      class PersonType extends LogicalType {
        _fromValue(val) {
          return new Person(val.friends);
        }

        _toValue(val) {
          return val;
        }
      }

      const schema = {
        type: 'record',
        name: 'Person',
        logicalType: 'person',
        fields: [{name: 'friends', type: {type: 'array', items: 'Person'}}],
      };
      const t = Type.forSchema(schema, {logicalTypes: {person: PersonType}});

      const p1 = new Person([new Person()]);
      const buf = t.binaryEncode(p1);
      const p2 = t.binaryDecode(buf);
      expect(p2 instanceof Person).toBeTruthy();
      expect(p2.friends[0] instanceof Person).toBeTruthy();
      expect(p2).toEqual(p1);
      expect(t.schema({exportAttrs: true})).toEqual(schema);
    });

    test('recursive dereferencing name', () => {
      class BoxType extends LogicalType {
        _fromValue(val) {
          return val.unboxed;
        }
        _toValue(any) {
          return {unboxed: any};
        }
      }

      const t = Type.forSchema(
        {
          name: 'BoxedMap',
          type: 'record',
          logicalType: 'box',
          fields: [
            {
              name: 'unboxed',
              type: {type: 'map', values: ['string', 'BoxedMap']},
            },
          ],
        },
        {logicalTypes: {box: BoxType}}
      );

      const v = {foo: 'hi', bar: {baz: {}}};
      expect(t.isValid({})).toBeTruthy();
      expect(t.isValid(v)).toBeTruthy();
      expect(t.binaryDecode(t.binaryEncode(v))).toEqual(v);
    });

    test('resolve underlying > logical', () => {
      const t1 = Type.forSchema({type: 'string'});
      const t2 = Type.forSchema(
        {
          type: 'long',
          logicalType: 'date',
        },
        {logicalTypes}
      );

      const d1 = new Date(Date.now());
      const buf = t1.binaryEncode('' + d1);
      const res = t2.createResolver(t1);
      expect(() => {
        t2.createResolver(Type.forSchema('float'));
      }).toThrow();
      const d2 = t2.binaryDecode(buf, res);
      expect('' + d2).toEqual('' + d1); // Rounding error on date objects.
    });

    test('resolve logical > underlying', () => {
      const t1 = Type.forSchema(
        {
          type: 'long',
          logicalType: 'date',
        },
        {logicalTypes}
      );
      const t2 = Type.forSchema({type: 'double'}); // Note long > double too.

      const d = new Date(Date.now());
      const buf = t1.binaryEncode(d);
      const res = t2.createResolver(t1);
      expect(() => {
        Type.forSchema('int').createResolver(t1);
      }).toThrow();
      expect(t2.binaryDecode(buf, res)).toBe(+d);
    });

    test('resolve logical type into a schema without the field', () => {
      const t1 = Type.forSchema(
        {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'age', type: {type: 'int', logicalType: 'age'}},
            {name: 'time', type: {type: 'long', logicalType: 'date'}},
          ],
        },
        {logicalTypes}
      );
      const t2 = Type.forSchema(
        {
          name: 'Person',
          type: 'record',
          fields: [{name: 'age', type: {type: 'int', logicalType: 'age'}}],
        },
        {logicalTypes}
      );

      const buf = t1.binaryEncode({age: 12, time: new Date()});

      const res = t2.createResolver(t1);
      const decoded = t2.binaryDecode(buf, res);
      expect(decoded.age).toBe(12);
      expect(decoded.time).toBe(undefined);
    });

    test('resolve union of logical > union of logical', () => {
      const t = Type.forSchema(['null', {type: 'int', logicalType: 'age'}], {
        logicalTypes,
        wrapUnions: true,
      });
      const resolver = t.createResolver(t);
      const v = {int: 34};
      expect(t.binaryDecode(t.binaryEncode(v), resolver)).toEqual(v);
    });

    test('even integer', () => {
      class EvenIntType extends LogicalType {
        _fromValue(val) {
          if (val !== (val | 0) || val % 2) {
            throw new Error('invalid');
          }
          return val;
        }

        _toValue(val) {
          return this._fromValue(val);
        }
      }

      const opts = {logicalTypes: {'even-integer': EvenIntType}};
      const t = Type.forSchema(
        {type: 'long', logicalType: 'even-integer'},
        opts
      );
      expect(t.isValid(2)).toBeTruthy();
      expect(!t.isValid(3)).toBeTruthy();
      expect(!t.isValid('abc')).toBeTruthy();
      expect(t.binaryDecode(Buffer.from([4]))).toBe(2);
      expect(t.clone(4)).toBe(4);
      expect(t.jsonDecode(JSON.parse('6'))).toBe(6);
      expect(t.schema()).toBe('long');
      expect(JSON.stringify(t.schema({exportAttrs: true}))).toEqual(
        '{"type":"long","logicalType":"even-integer"}'
      );
      expect(sut.RealType.isType(t)).toBeTruthy();
      expect(!sut.RealType.isType(t, 'int')).toBeTruthy();
      expect(sut.RealType.isType(t, 'logical')).toBeTruthy();
      expect(() => {
        t.clone(3);
      }).toThrow();
      expect(() => {
        t.jsonDecode(JSON.parse('5'));
      }).toThrow();
      expect(() => {
        t.binaryEncode(3);
      }).toThrow();
      expect(() => {
        t.binaryDecode(Buffer.from([2]));
      }).toThrow();
    });

    test('inside unwrapped union', () => {
      const t = Type.forSchema(
        [
          'null',
          {type: 'long', logicalType: 'age'},
          {type: 'string', logicalType: 'date'},
        ],
        {logicalTypes}
      );
      expect(t.isValid(new Date())).toBeTruthy();
      expect(t.isValid(34)).toBeTruthy();
      expect(t.isValid(null)).toBeTruthy();
      expect(!t.isValid(-123)).toBeTruthy();
    });

    test('inside unwrapped union ambiguous conversion', () => {
      const t = Type.forSchema(['long', {type: 'int', logicalType: 'age'}], {
        logicalTypes,
      });
      expect(t.isValid(-34)).toBeTruthy();
      expect(() => {
        t.isValid(32);
      }).toThrow(/ambiguous/);
    });

    test('inside unwrapped union with duplicate underlying type', () => {
      class FooType extends LogicalType {}
      expect(() => {
        Type.forSchema(['int', {type: 'int', logicalType: 'foo'}], {
          logicalTypes: {foo: FooType},
          wrapUnions: false,
        });
      }).toThrow(/duplicate/);
    });

    test('inside wrapped union', () => {
      class EvenIntType extends LogicalType {
        _fromValue(val) {
          if (val !== (val | 0) || val % 2) {
            throw new Error('invalid');
          }
          return val;
        }

        _toValue(val) {
          return this._fromValue(val);
        }
      }

      const t = Type.forSchema([{type: 'int', logicalType: 'even'}], {
        logicalTypes: {even: EvenIntType},
        wrapUnions: true,
      });
      expect(t.isValid({int: 2})).toBeTruthy();
      expect(!t.isValid({int: 3})).toBeTruthy();
    });

    test('of records inside wrapped union', () => {
      class PassThroughType extends LogicalType {
        _fromValue(val) {
          return val;
        }
        _toValue(val) {
          return val;
        }
      }

      const t = Type.forSchema(
        [
          {
            type: 'record',
            logicalType: 'pt',
            name: 'A',
            fields: [{name: 'a', type: 'int'}],
          },
          {
            type: 'record',
            logicalType: 'pt',
            name: 'B',
            fields: [{name: 'b', type: 'int'}],
          },
        ],
        {logicalTypes: {pt: PassThroughType}, wrapUnions: true}
      );
      expect(t.isValid({A: {a: 123}})).toBeTruthy();
      expect(t.isValid({B: {b: 456}})).toBeTruthy();
      expect(!t.isValid({B: {a: 456}})).toBeTruthy();
    });

    // Unions are slightly tricky to override with logical types since their
    // schemas aren't represented as objects.
    suite('union logical types', () => {
      const schema = [
        'null',
        {
          name: 'Person',
          type: 'record',
          fields: [
            {name: 'name', type: 'string'},
            {name: 'age', type: ['null', 'int'], default: null},
          ],
        },
      ];

      function createUnionTypeHook(Type) {
        const visited: unknown[] = [];
        return function (schema, opts) {
          if (Array.isArray(schema) && !~visited.indexOf(schema)) {
            visited.push(schema);
            return new Type(schema, opts);
          }
          return undefined;
        };
      }

      /**
       * A generic union type which exposes its values directly.
       *
       * This implementation predates the existence of the
       * `UnwrappedUnionType` currently in the built-in types. It can still be
       * used as an example to implement custom unwrapped unions (which would
       * be able to cover ambiguous unions).
       *
       */
      class UnwrappedUnionType extends LogicalType {
        _fromValue(val) {
          return val === null ? null : val[Object.keys(val)[0]!];
        }

        _toValue(any) {
          return this.underlyingType.clone(any, {wrapUnions: true});
        }
      }

      test('unwrapped', () => {
        const t1 = Type.forSchema(schema, {
          typeHook: createUnionTypeHook(UnwrappedUnionType),
          wrapUnions: true,
        });
        const obj = {name: 'Ann', age: 23};
        expect(t1.isValid(obj)).toBeTruthy();
        const buf = t1.binaryEncode(obj);
        const t2 = Type.forSchema(schema, {wrapUnions: true});
        expect(t2.binaryDecode(buf)).toEqual({
          Person: {name: 'Ann', age: {int: 23}},
        });
      });

      test('unwrapped with nested logical types', () => {
        const schema = [
          'null',
          {
            type: 'record',
            name: 'Foo',
            fields: [
              {
                name: 'date',
                type: ['null', {type: 'long', logicalType: 'timestamp-millis'}],
              },
            ],
          },
        ];
        const t1 = Type.forSchema(schema, {
          logicalTypes: {'timestamp-millis': DateType},
          typeHook: createUnionTypeHook(UnwrappedUnionType),
          wrapUnions: true,
        });
        const obj = {date: new Date(1234)};
        expect(t1.isValid(obj)).toBeTruthy();
        const buf = t1.binaryEncode(obj);
        const t2 = Type.forSchema(schema, {wrapUnions: true});
        expect(t2.binaryDecode(buf)).toEqual({Foo: {date: {long: 1234}}});
      });

      test('optional', () => {
        /**
         * A basic optional type.
         *
         * It assumes an underlying union of the form `["null", ???]`.
         *
         * Enhancements include:
         *
         * + Performing a check in the constructor on the underlying type (i.e.
         *   union with the correct form).
         * + Code-generating the conversion methods (especially a constructor
         *   for `_toValue`).
         *
         */
        class OptionalType extends LogicalType {
          constructor(schema, opts) {
            super(schema, opts);
            const type = this.underlyingType.types[1];
            this.name = type.branchName;
          }

          _fromValue(val) {
            return val === null ? null : val[this.name];
          }

          _toValue(any) {
            if (any === null) {
              return null;
            }
            const obj = {};
            obj[this.name] = any;
            return obj;
          }
        }

        const t1 = Type.forSchema(schema, {
          typeHook: createUnionTypeHook(OptionalType),
          wrapUnions: true,
        });
        const obj = {name: 'Ann', age: 23};
        expect(t1.isValid(obj)).toBeTruthy();
        const buf = t1.binaryEncode(obj);
        const t2 = Type.forSchema(schema, {wrapUnions: true});
        expect(t2.binaryDecode(buf)).toEqual({
          Person: {name: 'Ann', age: {int: 23}},
        });
      });
    });
  });

  suite('Type.forSchema', () => {
    test('null type', () => {
      expect(() => {
        Type.forSchema(null);
      }).toThrow();
    });

    test('unknown types', () => {
      expect(() => {
        Type.forSchema('a');
      }).toThrow();
      expect(() => {
        Type.forSchema({type: 'b'});
      }).toThrow();
    });

    test('namespaced type', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Human',
        namespace: 'earth',
        fields: [
          {
            name: 'id',
            type: {type: 'fixed', name: 'Id', size: 2, namespace: 'all'},
          },
          {
            name: 'alien',
            type: {
              type: 'record',
              name: 'Alien',
              namespace: 'all',
              fields: [
                {name: 'friend', type: 'earth.Human'},
                {name: 'id', type: 'Id'},
              ],
            },
          },
        ],
      });
      expect(type.name).toBe('earth.Human');
      expect(type.fields[0].type.name).toBe('all.Id');
      expect(type.fields[1].type.name).toBe('all.Alien');
    });

    test('namespace scope', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Human',
        namespace: 'earth',
        fields: [
          {
            name: 'id1',
            type: {type: 'fixed', name: 'Id', size: 2, namespace: 'all'},
          },
          {
            name: 'id2',
            type: {type: 'fixed', name: 'Id', size: 4},
          },
        ],
      });
      expect(type.name).toBe('earth.Human');
      expect(type.fields[0].type.name).toBe('all.Id');
      expect(type.fields[1].type.name).toBe('earth.Id');
    });

    test('namespace reset', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Human',
        namespace: 'earth',
        fields: [
          {
            name: 'id1',
            type: {type: 'fixed', name: 'Id', size: 2},
          },
          {
            name: 'id2',
            type: {type: 'fixed', name: 'Id', size: 4, namespace: ''},
          },
        ],
      });
      expect(type.name).toBe('earth.Human');
      expect(type.fields[0].type.name).toBe('earth.Id');
      expect(type.fields[1].type.name).toBe('Id');
    });

    test('namespace reset with qualified name', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'earth.Human',
        namespace: '',
        fields: [{name: 'id', type: {type: 'fixed', name: 'Id', size: 2}}],
      });
      expect(type.name).toBe('earth.Human');
      expect(type.fields[0].type.name).toBe('Id');
    });

    test('absolute reference', () => {
      const type = Type.forSchema({
        type: 'record',
        namespace: 'earth',
        name: 'Human',
        fields: [
          {
            name: 'id1',
            type: {type: 'fixed', name: 'Id', namespace: '', size: 2},
          },
          {name: 'id2', type: '.Id'}, // Not `earth.Id`.
          {name: 'id3', type: '.string'}, // Also works with primitives.
        ],
      });
      expect(type.name).toBe('earth.Human');
      expect(type.fields[1].type.name).toBe('Id');
    });

    test('wrapped primitive', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'nothing', type: {type: 'null'}}],
      });
      expect(type.fields[0].type.constructor).toBe(builtins.NullType);
    });

    test('fromBuffer truncated', () => {
      const type = Type.forSchema('int');
      expect(() => {
        type.binaryDecode(Buffer.from([128]));
      }).toThrow();
    });

    test('fromBuffer bad resolver', () => {
      const type = Type.forSchema('int');
      expect(() => {
        type.binaryDecode(Buffer.from([0]), 123, {});
      }).toThrow();
    });

    test('fromBuffer trailing', () => {
      const type = Type.forSchema('int');
      expect(() => {
        type.binaryDecode(Buffer.from([0, 2]));
      }).toThrow();
    });

    test('fromBuffer trailing with resolver', () => {
      const type = Type.forSchema('int');
      const resolver = type.createResolver(Type.forSchema(['int']));
      expect(type.binaryDecode(Buffer.from([0, 2]), resolver)).toBe(1);
    });

    test('toBuffer', () => {
      const type = Type.forSchema('int');
      expect(() => {
        type.binaryEncode('abc');
      }).toThrow();
      expect(() => {
        type.binaryEncode(123);
      }).not.toThrow();
    });

    test('toBuffer and resize', () => {
      const type = Type.forSchema('string');
      expect(type.binaryEncode('\x01', 1)).toEqual(Buffer.from([2, 1]));
    });

    test('type hook', () => {
      const refs: unknown[] = [];
      const ts: {name: string}[] = [];
      const o = {
        type: 'record',
        name: 'Human',
        fields: [
          {name: 'age', type: 'int'},
          {name: 'name', type: {type: 'string'}},
        ],
      };
      Type.forSchema(o, {typeHook: hook});
      expect(ts.length).toBe(1);
      expect(ts[0]!.name).toBe('Human');

      function hook(schema, opts) {
        if (~refs.indexOf(schema)) {
          // Already seen this schema.
          return undefined;
        }
        refs.push(schema);

        const type = Type.forSchema(schema, opts);
        if (type instanceof builtins.RecordType) {
          ts.push(type);
        }
        return type;
      }
    });

    test('type hook invalid return value', () => {
      expect(() => {
        Type.forSchema({type: 'int'}, {typeHook: hook});
      }).toThrow();

      function hook() {
        return 'int';
      }
    });

    test('type hook for aliases', () => {
      const a1 = {
        type: 'record',
        name: 'R1',
        fields: [{name: 'r2', type: 'R2'}],
      };
      const a2 = {
        type: 'record',
        name: 'R2',
        fields: [{name: 'r1', type: 'R1'}],
      };
      const opts = {typeHook: hook, registry: {}};
      Type.forSchema(a1, opts);
      expect(Object.keys(opts.registry)).toEqual(['R1', 'R2']);

      function hook(name, opts) {
        if (name === 'R2') {
          return Type.forSchema(a2, opts);
        }
        return undefined;
      }
    });

    test('fingerprint', () => {
      const t = Type.forSchema('int');
      const buf = Buffer.from('ef524ea1b91e73173d938ade36c1db32', 'hex');
      expect(t.fingerprint('md5')).toEqual(buf);
      expect(t.fingerprint()).toEqual(buf);
    });

    test('getSchema default', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Human',
        fields: [
          {name: 'id1', type: ['string', 'null'], default: ''},
          {name: 'id2', type: ['null', 'string'], default: null},
        ],
      });
      expect(type.schema()).toEqual({
        type: 'record',
        name: 'Human',
        fields: [
          {name: 'id1', type: ['string', 'null']}, // Stripped defaults.
          {name: 'id2', type: ['null', 'string']},
        ],
      });
    });

    test('invalid unwrapped union default', () => {
      expect(() => {
        Type.forSchema(
          {
            name: 'Person',
            type: 'record',
            fields: [{name: 'id', type: ['null', 'int'], default: 2}],
          },
          {wrapUnions: false}
        );
      }).toThrow(/invalid "null"/);
    });

    test('anonymous types', () => {
      const t = Type.forSchema({
        type: 'record',
        fields: [{name: 'foo', type: 'int'}],
      });
      expect(t.name).toBe(undefined);
      expect(t.branchName).toBe('record');
      expect(t.isValid({foo: 3})).toBeTruthy();
      expect(() => {
        Type.forSchema({name: '', type: 'record', fields: []});
      }).toThrow();
    });

    test('auto union wrapping', () => {
      const t = Type.forSchema(
        {
          type: 'record',
          fields: [
            {name: 'wrapped', type: ['int', 'double']}, // Ambiguous.
            {name: 'unwrapped', type: ['string', 'int']}, // Non-ambiguous.
          ],
        },
        {wrapUnions: 'AUTO'}
      );
      expect(
        Type.isType(t.field('wrapped').type, 'union:wrapped')
      ).toBeTruthy();
      expect(
        Type.isType(t.field('unwrapped').type, 'union:unwrapped')
      ).toBeTruthy();
    });

    test('union projection', () => {
      const Dog = {
        type: 'record',
        name: 'Dog',
        fields: [{type: 'string', name: 'bark'}],
      };
      const Cat = {
        type: 'record',
        name: 'Cat',
        fields: [{type: 'string', name: 'meow'}],
      };
      const animalTypes = [Dog, Cat];

      let callsToWrapUnions = 0;
      const wrapUnions = (types) => {
        callsToWrapUnions++;
        expect(types.map((t) => t.name)).toEqual(['Dog', 'Cat']);
        return (animal) => {
          const animalType = ((animal) => {
            if ('bark' in animal) {
              return 'Dog';
            } else if ('meow' in animal) {
              return 'Cat';
            }
            throw new Error('Unknown animal');
          })(animal);
          return types.indexOf(types.find((type) => type.name === animalType));
        };
      };

      // Ambiguous, but we have a projection function
      const Animal = Type.forSchema(animalTypes, {wrapUnions});
      Animal.binaryEncode({meow: '🐈'});
      expect(callsToWrapUnions).toBe(1);
      expect(() => Animal.binaryEncode({snap: '🐊'})).toThrow(/Unknown animal/);
    });

    test('union projection with fallback', () => {
      const t = Type.forSchema(
        {
          type: 'record',
          fields: [
            {name: 'wrapped', type: ['int', 'double']}, // Ambiguous.
          ],
        },
        {wrapUnions: () => undefined}
      );
      expect(
        Type.isType(t.field('wrapped').type, 'union:wrapped')
      ).toBeTruthy();
    });

    test('invalid wrap unions option', () => {
      expect(() => {
        Type.forSchema('string', {wrapUnions: 'FOO'});
      }).toThrow(/invalid wrap unions option/);
      expect(() => {
        Type.forSchema('string', {wrapUnions: 123});
      }).toThrow(/invalid wrap unions option/);
    });
  });

  suite('jsonDecode', () => {
    test('int', () => {
      const t = Type.forSchema('int');
      expect(t.jsonDecode(JSON.parse('2'))).toBe(2);
      expect(() => {
        t.jsonDecode(JSON.parse('"a"'));
      }).toThrow();
    });

    test('string', () => {
      const t = Type.forSchema('string');
      expect(t.jsonDecode(JSON.parse('"2"'))).toBe('2');
      expect(() => {
        t.jsonDecode(JSON.parse('a'));
      }).toThrow();
    });

    test('coerce buffers', () => {
      const t = Type.forSchema({
        name: 'Ids',
        type: 'record',
        fields: [{name: 'id1', type: {name: 'Id1', type: 'fixed', size: 2}}],
      });
      const o = {id1: Buffer.from([0, 1])};
      const s = '{"id1": "\\u0000\\u0001"}';
      const c = t.jsonDecode(JSON.parse(s));
      expect(c).toEqual(o);
      expect(c instanceof t.recordConstructor).toBeTruthy();
    });
  });

  suite('toString', () => {
    test('int', () => {
      const t = Type.forSchema('int');
      expect(JSON.stringify(t.jsonEncode(2))).toBe('2');
      expect(() => {
        JSON.stringify(t.jsonEncode('a'));
      }).toThrow();
    });
  });

  suite('resolve', () => {
    test('non type', () => {
      const t = Type.forSchema({type: 'map', values: 'int'});
      const obj = {type: 'map', values: 'int'};
      expect(() => {
        t.createResolver(obj);
      }).toThrow();
    });

    test('union to valid wrapped union', () => {
      const t1 = Type.forSchema(['int', 'string']);
      const t2 = Type.forSchema(['null', 'string', 'long'], {wrapUnions: true});
      const resolver = t2.createResolver(t1);
      const buf = t1.binaryEncode(12);
      expect(t2.binaryDecode(buf, resolver)).toEqual({long: 12});
    });

    test('union to invalid union', () => {
      const t1 = Type.forSchema(['int', 'string']);
      const t2 = Type.forSchema(['null', 'long']);
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
    });

    test('wrapped union to non union', () => {
      const t1 = Type.forSchema(['int', 'long'], {wrapUnions: true});
      const t2 = Type.forSchema('long');
      const resolver = t2.createResolver(t1);
      let buf = t1.binaryEncode({int: 12});
      expect(t2.binaryDecode(buf, resolver)).toBe(12);
      buf = Buffer.from([4, 0]);
      expect(() => {
        t2.binaryDecode(buf, resolver);
      }).toThrow();
    });

    test('union to non union', () => {
      const t1 = Type.forSchema(['bytes', 'string']);
      const t2 = Type.forSchema('bytes');
      const resolver = t2.createResolver(t1);
      const buf = t1.binaryEncode('\x01\x02');
      expect(t2.binaryDecode(buf, resolver)).toEqual(Buffer.from([1, 2]));
    });

    test('union to invalid non union', () => {
      const t1 = Type.forSchema(['int', 'long'], {wrapUnions: true});
      const t2 = Type.forSchema('int');
      expect(() => {
        t2.createResolver(t1);
      }).toThrow();
    });

    test('anonymous types', () => {
      const t1 = Type.forSchema({type: 'fixed', size: 2});
      const t2 = Type.forSchema({
        type: 'fixed',
        size: 2,
        namespace: 'foo',
        aliases: ['Id'],
      });
      const t3 = Type.forSchema({type: 'fixed', size: 2, name: 'foo.Id'});
      expect(() => {
        t1.createResolver(t3);
      }).toThrow();
      expect(() => {
        t2.createResolver(t3);
      }).not.toThrow();
      expect(() => {
        t3.createResolver(t1);
      }).not.toThrow();
    });

    test('ignore namespaces', () => {
      const t1 = Type.forSchema({type: 'fixed', name: 'foo.Two', size: 2});
      const t2 = Type.forSchema({
        type: 'fixed',
        size: 2,
        name: 'bar.Deux',
        aliases: ['bar.Two'],
      });
      expect(() => {
        t1.createResolver(t2);
      }).toThrow();
      expect(() => {
        t2.createResolver(t1, {ignoreNamespaces: true});
      }).not.toThrow();
      const t3 = Type.forSchema({type: 'fixed', size: 2, name: 'Two'});
      expect(() => {
        t3.createResolver(t1);
      }).toThrow();
      expect(() => {
        t3.createResolver(t1, {ignoreNamespaces: true});
      }).not.toThrow();
    });
  });

  suite('type references', () => {
    test('null', () => {
      expect(() => {
        Type.forSchema(null);
      }).toThrow(/did you mean/);
    });

    test('existing', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [{name: 'so', type: 'Person'}],
      });
      expect(type).toBe(type.fields[0].type);
    });

    test('namespaced', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        fields: [
          {
            name: 'so',
            type: {
              type: 'record',
              name: 'Person',
              fields: [{name: 'age', type: 'int'}],
              namespace: 'a',
            },
          },
        ],
      });
      expect(type.name).toBe('Person');
      expect(type.fields[0].type.name).toBe('a.Person');
    });

    test('namespaced global', () => {
      const type = Type.forSchema({
        type: 'record',
        name: '.Person',
        namespace: 'earth',
        fields: [
          {
            name: 'gender',
            type: {type: 'enum', name: 'Gender', symbols: ['F', 'M']},
          },
        ],
      });
      expect(type.name).toBe('Person');
      expect(type.fields[0].type.name).toBe('earth.Gender');
    });

    test('redefining', () => {
      expect(() => {
        Type.forSchema({
          type: 'record',
          name: 'Person',
          fields: [
            {
              name: 'so',
              type: {
                type: 'record',
                name: 'Person',
                fields: [{name: 'age', type: 'int'}],
              },
            },
          ],
        });
      }).toThrow();
    });

    test('missing', () => {
      expect(() => {
        Type.forSchema({
          type: 'record',
          name: 'Person',
          fields: [{name: 'so', type: 'Friend'}],
        });
      }).toThrow();
    });

    test('redefining primitive', () => {
      expect(() => {
        Type.forSchema({type: 'fixed', name: 'int', size: 2});
      }).toThrow();
      expect(() => {
        Type.forSchema({type: 'fixed', name: 'int', size: 2, namespace: 'a'});
      }).toThrow();
    });

    test('aliases', () => {
      const type = Type.forSchema({
        type: 'record',
        name: 'Person',
        namespace: 'a',
        aliases: ['Human', 'b.Being'],
        fields: [{name: 'age', type: 'int'}],
      });
      expect(type.aliases).toEqual(['a.Human', 'b.Being']);
    });

    test('invalid', () => {
      // Name.
      expect(() => {
        Type.forSchema({type: 'fixed', name: 'ID$', size: 3});
      }).toThrow();
      // Namespace.
      expect(() => {
        Type.forSchema({type: 'fixed', name: 'ID', size: 3, namespace: '1a'});
      }).toThrow();
      // Qualified.
      expect(() => {
        Type.forSchema({type: 'fixed', name: 'a.2.ID', size: 3});
      }).toThrow();
    });

    test('anonymous types', () => {
      const t = Type.forSchema([
        {type: 'enum', symbols: ['A']},
        'int',
        {type: 'record', fields: [{name: 'foo', type: 'string'}]},
      ]);
      expect(JSON.stringify(t.schema())).toBe(
        '[{"type":"enum","symbols":["A"]},"int",{"type":"record","fields":[' +
          '{"name":"foo","type":"string"}]}]'
      );
    });
  });

  suite('decode', () => {
    test('long valid', () => {
      const t = Type.forSchema('long');
      const buf = Buffer.from([0, 128, 2, 0]);
      const res = t.binaryDecodeAt(buf, 1);
      expect(res).toEqual({value: 128, offset: 3});
    });

    test('bytes invalid', () => {
      const t = Type.forSchema('bytes');
      const buf = Buffer.from([4, 1]);
      const res = t.binaryDecodeAt(buf, 0);
      expect(res).toEqual({value: undefined, offset: -1});
    });
  });

  suite('encode', () => {
    test('int valid', () => {
      const t = Type.forSchema('int');
      const buf = Buffer.alloc(2);
      buf.fill(0);
      const n = t.binaryEncodeAt(5, buf, 1);
      expect(n).toBe(2);
      expect(buf).toEqual(Buffer.from([0, 10]));
    });

    test('too short', () => {
      const t = Type.forSchema('string');
      const buf = Buffer.alloc(1);
      const n = t.binaryEncodeAt('\x01\x02', buf, 0);
      expect(n).toBe(-2);
    });

    test('invalid', () => {
      const t = Type.forSchema('float');
      const buf = Buffer.alloc(2);
      expect(() => {
        t.binaryEncodeAt('hi', buf, 0);
      }).toThrow();
    });

    test('invalid offset', () => {
      const t = Type.forSchema('string');
      const buf = Buffer.alloc(2);
      expect(() => {
        t.binaryEncodeAt('hi', buf, -1);
      }).toThrow();
    });
  });

  suite('inspect', () => {
    test('type', () => {
      expect(Type.forSchema('int').inspect()).toBe('<IntType>');
      expect(Type.forSchema({type: 'map', values: 'string'}).inspect()).toBe(
        '<MapType {"values":"string"}>'
      );
      expect(
        Type.forSchema({type: 'fixed', name: 'Id', size: 2}).inspect()
      ).toBe('<FixedType "Id">');
    });

    test('resolver', () => {
      const t1 = Type.forSchema('int');
      const t2 = Type.forSchema('double');
      const resolver = t2.createResolver(t1);
      expect(resolver.inspect()).toBe('<Resolver>');
    });
  });

  test('equals', () => {
    const t1 = Type.forSchema('int');
    const t2 = Type.forSchema('int');
    expect(t1.equals(t2)).toBeTruthy();
    expect(t2.equals(t1)).toBeTruthy();
    expect(!t1.equals(Type.forSchema('long'))).toBeTruthy();
    expect(!t1.equals(null)).toBeTruthy();
  });

  test('equals strict', () => {
    const t1 = Type.forSchema({
      type: 'record',
      name: 'Foo',
      fields: [{name: 'foo', type: 'int', default: 0}],
    });
    const t2 = Type.forSchema({
      type: 'record',
      name: 'Foo',
      fields: [{name: 'foo', type: 'int', default: 1}],
    });
    expect(t1.equals(t2)).toBeTruthy();
    expect(!t1.equals(t2, {strict: true})).toBeTruthy();
  });

  test('documentation', () => {
    expect(Type.forSchema('int').doc).toBe(undefined);
    const t1 = Type.forSchema({
      type: 'record',
      doc: 'A foo.',
      fields: [{name: 'bar', doc: 'Bar', type: 'int'}],
    });
    expect(t1.doc).toBe('A foo.');
    expect(t1.field('bar').doc).toBe('Bar');
    const t2 = Type.forSchema({type: 'int', doc: 'A foo.'});
    expect(t2.doc).toBe(undefined);
  });

  test('isType', () => {
    const t = Type.forSchema('int');
    expect(sut.RealType.isType(t)).toBeTruthy();
    expect(sut.RealType.isType(t, 'int')).toBeTruthy();
    expect(!sut.RealType.isType()).toBeTruthy();
    expect(!sut.RealType.isType('int')).toBeTruthy();
    expect(!sut.RealType.isType(() => {})).toBeTruthy();
  });

  test('reset', () => {
    sut.RealType.__reset(0);
    const t = Type.forSchema('string');
    const buf = t.binaryEncode('\x01');
    expect(buf).toEqual(Buffer.from([2, 1]));
  });

  suite('forTypes', () => {
    const combine = Type.forTypes;

    test('empty', () => {
      expect(() => {
        combine([]);
      }).toThrow();
    });

    test('numbers', () => {
      const t1 = Type.forSchema('int');
      const t2 = Type.forSchema('long');
      const t3 = Type.forSchema('float');
      const t4 = Type.forSchema('double');
      expect(combine([t1, t2])).toBe(t2);
      expect(combine([t1, t2, t3, t4])).toBe(t4);
      expect(combine([t3, t2])).toBe(t3);
      expect(combine([t2])).toBe(t2);
    });

    test('string & int', () => {
      const t1 = Type.forSchema('int');
      const t2 = Type.forSchema('string');
      assertUnionsEqual(combine([t1, t2]), Type.forSchema(['int', 'string']));
    });

    test('records & maps', () => {
      const t1 = Type.forSchema({
        type: 'record',
        fields: [{name: 'foo', type: 'int', default: 2}],
      });
      const t2 = Type.forSchema({type: 'map', values: 'string'});
      let t3;
      t3 = combine([t1, t2]);
      assertUnionsEqual(t3.valuesType, Type.forSchema(['int', 'string']));
      t3 = combine([t2, t1]);
      assertUnionsEqual(t3.valuesType, Type.forSchema(['int', 'string']));
    });

    test('arrays', () => {
      const t1 = Type.forSchema({type: 'array', items: 'null'});
      const t2 = Type.forSchema({type: 'array', items: 'int'});
      const t3 = combine([t1, t2]);
      assertUnionsEqual(t3.itemsType, Type.forSchema(['null', 'int']));
    });

    test('field single default', () => {
      const t1 = Type.forSchema({
        type: 'record',
        fields: [{name: 'foo', type: 'int', default: 2}],
      });
      const t2 = Type.forSchema({
        type: 'record',
        fields: [],
      });
      const t3 = combine([t1, t2], {strictDefaults: true});
      expect(t3.schema({exportAttrs: true})).toEqual({
        type: 'record',
        fields: [{name: 'foo', type: 'int', default: 2}],
      });
    });

    test('field multiple types default', () => {
      const t1 = Type.forSchema({
        type: 'record',
        fields: [{name: 'foo', type: 'string'}],
      });
      const t2 = Type.forSchema({
        type: 'record',
        fields: [{name: 'foo', type: 'int', default: 2}],
      });
      const t3 = combine([t1, t2], {strictDefaults: true});
      expect(t3.schema({exportAttrs: true})).toEqual({
        type: 'record',
        fields: [
          // Int should be first in the union.
          {name: 'foo', type: ['int', 'string'], default: 2},
        ],
      });
    });

    test('missing fields no null default', () => {
      const t1 = Type.forSchema({
        type: 'record',
        fields: [
          {name: 'foo', type: 'int'},
          {name: 'bar', type: 'string'},
        ],
      });
      const t2 = Type.forSchema({
        type: 'record',
        fields: [{name: 'bar', type: 'string'}],
      });
      let t3;
      t3 = combine([t1, t2]);
      expect(t3.schema({exportAttrs: true})).toEqual({
        type: 'record',
        fields: [
          // The null branch should always be first here.
          {name: 'foo', type: ['null', 'int'], default: null},
          {name: 'bar', type: 'string'},
        ],
      });
      t3 = combine([t1, t2], {strictDefaults: true});
      assertUnionsEqual(t3.valuesType, Type.forSchema(['int', 'string']));
    });

    test('logical types', () => {
      class EvenType extends LogicalType {
        _fromValue(val) {
          return 2 * val;
        }
        _toValue(any) {
          if (any === (any | 0) && any % 2 === 0) {
            return any / 2;
          }
          return undefined;
        }
      }

      class OddType extends LogicalType {
        _fromValue(val) {
          return 2 * val + 1;
        }
        _toValue(any) {
          if (any === (any | 0) && any % 2 === 1) {
            return any / 2;
          }
          return undefined;
        }
      }

      const opts = {logicalTypes: {even: EvenType, odd: OddType}};

      const t1 = Type.forSchema({type: 'int', logicalType: 'even'}, opts);
      const t2 = Type.forSchema({type: 'long', logicalType: 'odd'}, opts);
      assertUnionsEqual(combine([t1, t2]), Type.forSchema([t1, t2]));
      expect(() => {
        combine([t1, t1]);
      }).toThrow();
    });

    test('invalid wrapped union', () => {
      const t1 = Type.forSchema(['int'], {wrapUnions: true});
      const t2 = Type.forSchema('string');
      expect(() => {
        combine([t1, t2]);
      }).toThrow(/cannot combine/);
    });

    test('error while creating wrapped union', () => {
      const opts = {typeHook: hook, wrapUnions: false};
      const t1 = Type.forSchema(['int'], {wrapUnions: true});
      const t2 = Type.forSchema(['string'], {wrapUnions: true});
      expect(() => {
        combine([t1, t2], opts);
      }).toThrow(/foo/);
      expect(!opts.wrapUnions).toBeTruthy();

      function hook() {
        throw new Error('foo');
      }
    });

    test('inconsistent wrapped union', () => {
      const t1 = Type.forSchema([{type: 'fixed', name: 'Id', size: 2}], {
        wrapUnions: true,
      });
      const t2 = Type.forSchema([{type: 'fixed', name: 'Id', size: 3}], {
        wrapUnions: true,
      });
      expect(() => {
        combine([t1, t2]);
      }).toThrow(/inconsistent/);
    });

    test('valid wrapped unions', () => {
      const opts = {wrapUnions: true};
      const t1 = Type.forSchema(['int', 'string', 'null'], opts);
      const t2 = Type.forSchema(['null', 'long'], opts);
      assertUnionsEqual(
        combine([t1, t2]),
        Type.forSchema(['int', 'long', 'string', 'null'], opts)
      );
    });

    test('valid unwrapped unions', () => {
      const t1 = Type.forSchema(['int', 'string', 'null']);
      const t2 = Type.forSchema(['null', 'long']);
      assertUnionsEqual(
        combine([t1, t2]),
        Type.forSchema(['long', 'string', 'null'])
      );
    });

    test('buffers', () => {
      const t1 = Type.forSchema({type: 'fixed', size: 2});
      const t2 = Type.forSchema({type: 'fixed', size: 4});
      const t3 = Type.forSchema('bytes');
      expect(combine([t1, t1])).toBe(t1);
      expect(combine([t1, t3])).toBe(t3);
      expect(combine([t1, t2]).equals(t3)).toBeTruthy();
    });

    test('strings', () => {
      const t1 = Type.forSchema({type: 'enum', symbols: ['A', 'b']});
      const t2 = Type.forSchema({type: 'enum', symbols: ['A', 'B']});
      const t3 = Type.forSchema('string');
      let symbols;
      symbols = combine([t1, t1]).symbols.slice();
      expect(symbols.sort()).toEqual(['A', 'b']);
      expect(combine([t1, t3])).toBe(t3);
      expect(combine([t1, t2, t3])).toBe(t3);
      symbols = combine([t1, t2]).symbols.slice();
      expect(symbols.sort()).toEqual(['A', 'B', 'b']);
    });

    test('strings', () => {
      const opts = {wrapUnions: true};
      const t1 = Type.forSchema(['null', 'int'], opts);
      const t2 = Type.forSchema(['null', 'long', 'string'], opts);
      const t3 = Type.forSchema(['string'], opts);
      const t4 = combine([t1, t2, t3]);
      expect(t4.schema()).toEqual(['null', 'int', 'long', 'string']);
    });
  });

  suite('forValue', () => {
    const infer = Type.forValue;

    test('numbers', () => {
      expect(infer(1).typeName).toBe('int');
      expect(infer(1.2).typeName).toBe('float');
      expect(infer(9007199254740991).typeName).toBe('double');
    });

    test('function', () => {
      expect(() => {
        infer(() => {});
      }).toThrow();
    });

    test('record', () => {
      const t = infer({b: true, n: null, s: '', f: Buffer.alloc(0)});
      expect(t.schema()).toEqual({
        type: 'record',
        fields: [
          {name: 'b', type: 'boolean'},
          {name: 'n', type: 'null'},
          {name: 's', type: 'string'},
          {name: 'f', type: 'bytes'},
        ],
      });
    });

    test('empty array', () => {
      // Mostly check that the sentinel behaves correctly.
      const t1 = infer({0: [], 1: [true]});
      expect(t1.valuesType.itemsType.typeName).toBe('boolean');
      const t2 = infer({0: [], 1: [true], 2: [null]});
      assertUnionsEqual(
        t2.valuesType.itemsType,
        Type.forSchema(['boolean', 'null'])
      );
      const t3 = infer({0: [], 1: []});
      expect(t3.valuesType.itemsType.typeName).toBe('null');
    });

    test('value hook', () => {
      const t = infer({foo: 23, bar: 'hi'}, {valueHook: hook});
      expect(t.field('foo').type.typeName).toBe('long');
      expect(t.field('bar').type.typeName).toBe('string');
      expect(() => {
        infer({foo() {}}, {valueHook: hook});
      }).toThrow();

      function hook(val, opts) {
        if (typeof val == 'number') {
          return Type.forSchema('long', opts);
        }
        if (typeof val == 'function') {
          // This will throw an error.
          return null;
        }
        return undefined;
      }
    });

    test('type hook array', () => {
      let i = 1;
      const t = infer([{foo: 2}, {foo: 3}], {typeHook: hook}).itemsType;
      expect(t.name).toBe('Foo3');
      expect(t.field('foo').type.typeName).toBe('int');

      function hook(schema) {
        if (schema.type !== 'record') {
          return;
        }
        schema.name = 'Foo' + i++;
      }
    });

    test('type hook nested array', () => {
      let i = 1;
      const outer = infer([[{foo: 2}], [{foo: 3}]], {typeHook: hook});
      const inner = outer.itemsType.itemsType;
      expect(inner.name).toBe('Foo3');
      expect(inner.field('foo').type.typeName).toBe('int');

      function hook(schema) {
        if (schema.type !== 'record') {
          return;
        }
        schema.name = 'Foo' + i++;
      }
    });
  });
});

function testType(Type, data, invalidSchemas?) {
  data.forEach((elem) => {
    test('roundtrip', () => {
      const type = new Type(elem.schema);
      elem.valid.forEach((v) => {
        expect(type.isValid(v), '' + v).toBeTruthy();
        const fn = elem.check || assert.deepEqual;
        fn(type.binaryDecode(type.binaryEncode(v)), v);
        fn(type.jsonDecode(JSON.parse(JSON.stringify(type.jsonEncode(v)))), v);
      });
      elem.invalid.forEach((v) => {
        expect(!type.isValid(v), '' + v).toBeTruthy();
        expect(() => {
          type.isValid(v, {errorHook: hook});
        }).toThrow();
        expect(() => {
          type.binaryEncode(v);
        }).toThrow();

        function hook() {
          throw new Error();
        }
      });
      let n = 50;
      while (n--) {
        // Run a few times to make sure we cover any branches.
        expect(type.isValid(type.random())).toBeTruthy();
      }
    });
  });

  test('skip', () => {
    data.forEach((elem) => {
      const fn = elem.check || assert.deepEqual;
      const items = elem.valid;
      if (items.length > 1) {
        const type = new Type(elem.schema);
        const buf = Buffer.alloc(1024);
        const tap = Tap.fromBuffer(buf);
        type._write(tap, items[0]);
        type._write(tap, items[1]);
        tap.pos = 0;
        type._skip(tap);
        fn(type._read(tap), items[1]);
      }
    });
  });

  if (invalidSchemas) {
    test('invalid', () => {
      invalidSchemas.forEach((schema) => {
        expect(() => {
          new Type(schema);
        }).toThrow();
      });
    });
  }
}

function getResolver(reader, writer) {
  return Type.forSchema(reader).createResolver(Type.forSchema(writer));
}

function floatEquals(a, b) {
  return Math.abs((a - b) / Math.min(a, b)) < 1e-7;
}

function invert(buf) {
  let len = buf.length;
  while (len--) {
    buf[len] = ~buf[len];
  }
}

function assertUnionsEqual(t1, t2) {
  // The order of branches in combined unions is undefined, this function
  // allows a safe equality check.
  expect(t1.types.length).toBe(t2.types.length);
  const b1 = utils.toMap(t1.types, (t) => {
    return t.branchName;
  });
  t2.types.forEach((t) => {
    expect(t.equals(b1[t.branchName])).toBeTruthy();
  });
}

function supportsErrorStacks() {
  return typeof Error.captureStackTrace == 'function' || Error().stack;
}
