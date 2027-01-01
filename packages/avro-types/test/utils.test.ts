import * as sut from '../src/utils.js';

suite('utils', () => {
  test('capitalize', () => {
    expect(sut.capitalize('abc')).toBe('Abc');
    expect(sut.capitalize('')).toBe('');
    expect(sut.capitalize('aBc')).toBe('ABc');
  });

  test('hasDuplicates', () => {
    expect(sut.hasDuplicates([1, 3, 1], undefined)).toBeTruthy();
    expect(!sut.hasDuplicates([], undefined)).toBeTruthy();
    expect(!sut.hasDuplicates(['ab', 'cb'], undefined)).toBeTruthy();
    expect(!sut.hasDuplicates(['toString'], undefined)).toBeTruthy();
    expect(
      sut.hasDuplicates(['ab', 'cb'], (s) => {
        return s[1];
      })
    ).toBeTruthy();
  });

  test('single index of', () => {
    expect(sut.singleIndexOf(null!, 1)).toBe(-1);
    expect(sut.singleIndexOf([2], 2)).toBe(0);
    expect(sut.singleIndexOf([3, 3], 3)).toBe(-2);
    expect(sut.singleIndexOf([2, 4], 4)).toBe(1);
  });

  test('abstract function', () => {
    expect(sut.abstractFunction).toThrow(Error);
  });

  suite('Lcg', () => {
    test('seed', () => {
      const r1 = new sut.Lcg(48);
      const r2 = new sut.Lcg(48);
      expect(r1.nextInt()).toBe(r2.nextInt());
    });

    test('integer', () => {
      const r = new sut.Lcg(48);
      let i;
      i = r.nextInt();
      expect(i >= 0 && i === (i | 0)).toBeTruthy();
      i = r.nextInt(1);
      expect(i).toBe(0);
      i = r.nextInt(1, 2);
      expect(i).toBe(1);
    });

    test('float', () => {
      const r = new sut.Lcg(48);
      let f;
      f = r.nextFloat();
      expect(0 <= f && f < 1).toBeTruthy();
      f = r.nextFloat(0);
      expect(f).toBe(0);
      f = r.nextFloat(1, 1);
      expect(f).toBe(1);
    });

    test('boolean', () => {
      const r = new sut.Lcg(48);
      expect(typeof r.nextBoolean() == 'boolean').toBeTruthy();
    });

    test('choice', () => {
      const r = new sut.Lcg(48);
      const arr = ['a'];
      expect(r.choice(arr), 'a').toBeTruthy();
      expect(() => {
        r.choice([]);
      }).toThrow();
    });

    test('string', () => {
      const r = new sut.Lcg(48);
      let s;
      s = r.nextString(10, 'aA#!');
      expect(s.length).toBe(10);
      s = r.nextString(5, '#!');
      expect(s.length).toBe(5);
    });
  });

  suite('Tap', () => {
    const Tap = sut.Tap;

    test('setData reuses Uint8Arrays and wraps Buffer slices', () => {
      const bytes = new Uint8Array([1, 2]);
      const tap = Tap.fromBuffer(bytes);
      expect(tap.arr).toBe(bytes);

      const buf = Buffer.from([0, 1, 2, 3]).subarray(1, 3);
      tap.setData(buf);
      expect(tap.arr.constructor).toBe(Uint8Array);
      buf[0] = 4;
      expect(tap.arr).toStrictEqual(new Uint8Array([4, 2]));
    });

    test('invalid fixed lengths leave the tap invalid', () => {
      for (const len of [-1, NaN, Infinity, 1.5, '2', undefined, 3]) {
        const tap = Tap.withCapacity(2);
        expect(tap.readFixed(len as number)).toBe(undefined);
        expect(!tap.isValid()).toBeTruthy();
        tap.setData(new Uint8Array([1, 2]));
        expect(tap.readFixed(2)).toEqual(new Uint8Array([1, 2]));
      }
    });

    suite('int & long', () => {
      test('check the last byte on reads and skips', () => {
        function check(method, size, max) {
          const buf = new Uint8Array(size);
          buf.fill(0x80);
          let tap = new Tap(buf.slice(0, -1));
          tap[method]();
          expect(!tap.isValid()).toBeTruthy();
          [max + 1, 0x80].forEach((last) => {
            buf[size - 1] = last;
            expect(() => {
              new Tap(buf)[method]();
            }).toThrow(/encoding/);
          });
          buf[size - 1] = max;
          tap = new Tap(buf);
          tap[method]();
          expect(tap.pos).toBe(size);
        }
        ['readInt', 'skipInt'].forEach((method) => {
          check(method, 5, 15);
        });
        ['readLong', 'skipLong', 'unpackLongBytes'].forEach((method) => {
          check(method, 10, 1);
        });
      });

      testWriterReader({
        elems: [0, -1, 109213, -1211, -1312411211, 900719925474090],
        reader() {
          return this.readLong();
        },
        skipper() {
          this.skipLong();
        },
        writer(n) {
          this.writeLong(n);
        },
      });

      test('write', () => {
        const tap = Tap.withCapacity(6);
        tap.writeLong(1440756011948);
        const buf = Buffer.from([0xd8, 0xce, 0x80, 0xbc, 0xee, 0x53]);
        expect(tap.isValid()).toBeTruthy();
        expect(buf.equals(tap.toBuffer())).toBeTruthy();
      });

      test('read', () => {
        const buf = Buffer.from([0xd8, 0xce, 0x80, 0xbc, 0xee, 0x53]);
        expect(Tap.fromBuffer(buf).readLong()).toBe(1440756011948);
      });
    });

    suite('boolean', () => {
      testWriterReader({
        elems: [true, false],
        reader() {
          return this.readBoolean();
        },
        skipper() {
          this.skipBoolean();
        },
        writer(b) {
          this.writeBoolean(b);
        },
      });
    });

    suite('float', () => {
      testWriterReader({
        elems: [1, 3, 1, -5, 1e9],
        reader() {
          return this.readFloat();
        },
        skipper() {
          this.skipFloat();
        },
        writer(b) {
          this.writeFloat(b);
        },
      });
    });

    suite('double', () => {
      testWriterReader({
        elems: [1, 3, 1, -5, 1e12],
        reader() {
          return this.readDouble();
        },
        skipper() {
          this.skipDouble();
        },
        writer(b) {
          this.writeDouble(b);
        },
      });
    });

    suite('string', () => {
      testWriterReader({
        elems: [
          'ahierw',
          '',
          'alh hewlii! rew',
          'sérialisation',
          'this string should be long enough that a different code path is exercised',
        ],
        reader() {
          return this.readString();
        },
        skipper() {
          this.skipString();
        },
        writer(s) {
          this.writeString(s);
        },
      });
    });

    suite('bytes', () => {
      testWriterReader({
        elems: [Buffer.from('abc'), Buffer.alloc(0), Buffer.from([1, 5, 255])],
        reader() {
          return this.readBytes();
        },
        skipper() {
          this.skipBytes();
        },
        writer(b) {
          this.writeBytes(b);
        },
      });
    });

    suite('fixed', () => {
      testWriterReader({
        elems: [Buffer.from([1, 5, 255])],
        reader() {
          return this.readFixed(3);
        },
        skipper() {
          this.skipFixed(3);
        },
        writer(b) {
          this.writeFixed(b, 3);
        },
      });
    });

    suite('pack & unpack longs', () => {
      test('unpack single byte', () => {
        const t = Tap.withCapacity(10);
        t.writeLong(5);
        t.pos = 0;
        expect(t.unpackLongBytes()).toEqual(
          Buffer.from([5, 0, 0, 0, 0, 0, 0, 0])
        );
        t.pos = 0;
        t.writeLong(-5);
        t.pos = 0;
        expect(t.unpackLongBytes()).toEqual(
          Buffer.from([-5, -1, -1, -1, -1, -1, -1, -1])
        );
        t.pos = 0;
      });

      test('unpack multiple bytes', () => {
        const t = Tap.withCapacity(10);
        let l, unpacked, dv;
        l = 18932;
        t.writeLong(l);
        t.pos = 0;
        unpacked = t.unpackLongBytes();
        dv = new DataView(
          unpacked.buffer,
          unpacked.byteOffset,
          unpacked.byteLength
        );
        expect(dv.getInt32(0, true)).toEqual(l);
        t.pos = 0;
        l = -3210984;
        t.writeLong(l);
        t.pos = 0;
        unpacked = t.unpackLongBytes();
        dv = new DataView(
          unpacked.buffer,
          unpacked.byteOffset,
          unpacked.byteLength
        );
        expect(dv.getInt32(0, true)).toEqual(l);
      });

      test('pack single byte', () => {
        const t = Tap.withCapacity(10);
        const b = Buffer.alloc(8);
        b.fill(0);
        b.writeInt32LE(12);
        t.packLongBytes(b);
        expect(t.pos).toBe(1);
        t.pos = 0;
        expect(t.readLong()).toEqual(12);
        t.pos = 0;
        b.writeInt32LE(-37);
        b.writeInt32LE(-1, 4);
        t.packLongBytes(b);
        expect(t.pos).toBe(1);
        t.pos = 0;
        expect(t.readLong()).toEqual(-37);
        t.pos = 0;
        b.writeInt32LE(-1);
        b.writeInt32LE(-1, 4);
        t.packLongBytes(b);
        expect(t.subarray(0, t.pos)).toEqual(Buffer.from([1]));
        t.pos = 0;
        expect(t.readLong()).toEqual(-1);
      });

      test('roundtrip', () => {
        roundtrip(1231514);
        roundtrip(-123);
        roundtrip(124124);
        roundtrip(109283109271);
        roundtrip(Number.MAX_SAFE_INTEGER);
        roundtrip(Number.MIN_SAFE_INTEGER);
        roundtrip(0);
        roundtrip(-1);

        function roundtrip(n) {
          const t1 = Tap.withCapacity(10);
          const t2 = Tap.withCapacity(10);
          t1.writeLong(n);
          t1.pos = 0;
          t2.packLongBytes(t1.unpackLongBytes());
          expect(t2).toEqual(t1);
        }
      });

      test('roundtrip bytes', () => {
        roundtrip(Buffer.from('0000000000000080', 'hex'));
        roundtrip(Buffer.from('ffffffffffffff7f', 'hex'));
        roundtrip(Buffer.from([0, 0, 0, 0, 0, 0, 0, 0]));
        roundtrip(Buffer.from('9007199254740995', 'hex'));

        function roundtrip(b1) {
          const t = Tap.withCapacity(10);
          t.packLongBytes(b1);
          t.pos = 0;
          const b2 = t.unpackLongBytes();
          expect(b2).toEqual(b1);
        }
      });
    });

    function testWriterReader(opts) {
      const size = opts.size;
      const elems = opts.elems;
      const writeFn = opts.writer;
      const readFn = opts.reader;
      const skipFn = opts.skipper;
      const name = opts.name || '';

      test('write read ' + name, () => {
        const tap = Tap.withCapacity(size || 1024);
        for (let i = 0, l = elems.length; i < l; i++) {
          tap.arr.fill(0);
          tap.pos = 0;
          const elem = elems[i];
          writeFn.call(tap, elem);
          tap.pos = 0;
          expect(readFn.call(tap)).toEqual(elem);
        }
      });

      test('read over ' + name, () => {
        const tap = Tap.withCapacity(0);
        readFn.call(tap); // Shouldn't throw.
        expect(!tap.isValid()).toBeTruthy();
      });

      test('write over ' + name, () => {
        const tap = Tap.withCapacity(0);
        writeFn.call(tap, elems[0]); // Shouldn't throw.
        expect(!tap.isValid()).toBeTruthy();
      });

      test('skip ' + name, () => {
        const tap = Tap.withCapacity(size || 1024);
        for (let i = 0, l = elems.length; i < l; i++) {
          tap.arr.fill(0);
          tap.pos = 0;
          const elem = elems[i];
          writeFn.call(tap, elem);
          const pos = tap.pos;
          tap.pos = 0;
          skipFn.call(tap, elem);
          expect(tap.pos).toBe(pos);
        }
      });
    }
  });
});
