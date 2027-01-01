// TODO: Make long comparison impervious to precision loss.
// TODO: Optimize binary comparison methods.

'use strict';

/** Various utilities used across this library. */
import * as platform from '#hash';

import {
  binaryStringToBuffer,
  bufCompare,
  bufEqual,
  bufferToBinaryString,
  compare,
  Tap,
} from './binary';

// Valid (field, type, and symbol) name regex.
const NAME_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*$/;

function isBufferLike(data: unknown): boolean {
  return data instanceof Uint8Array;
}

/**
 * Uppercase the first letter of a string.
 *
 * @param s {String} The string.
 */
function capitalize(s: string): string {
  return s.charAt(0).toUpperCase() + s.slice(1);
}

/**
 * Get option or default if undefined.
 *
 * @param opts {Object} Options.
 * @param key {String} Name of the option.
 * @param def {...} Default value.
 *
 * This is useful mostly for true-ish defaults and false-ish values (where the
 * usual `||` idiom breaks down).
 */
function getOption(opts: any, key: any, def?: any): any {
  const value = opts[key];
  return value === undefined ? def : value;
}

/**
 * Find index of value in array.
 *
 * @param arr {Array} Can also be a false-ish value.
 * @param v {Object} Value to find.
 *
 * Returns -1 if not found, -2 if found multiple times.
 */
function singleIndexOf(arr: ReadonlyArray<unknown>, v: unknown): number {
  let pos = -1;
  if (!arr) {
    return -1;
  }
  for (let i = 0, l = arr.length; i < l; i++) {
    if (arr[i] === v) {
      if (pos >= 0) {
        return -2;
      }
      pos = i;
    }
  }
  return pos;
}

/**
 * Convert array to map.
 *
 * @param arr {Array} Elements.
 * @param fn {Function} Function returning an element's key.
 */
function toMap(arr: any, fn: any): Record<string, any> {
  const obj: Record<string, any> = {};
  for (const elem of arr) {
    obj[fn(elem)] = elem;
  }
  return obj;
}

/**
 * Convert map to array of values (polyfill for `Object.values`).
 *
 * @param obj {Object} Map.
 */
function objectValues(obj: any): any[] {
  return Object.keys(obj).map((key) => {
    return obj[key];
  });
}

/**
 * Check whether an array has duplicates.
 *
 * @param arr {Array} The array.
 * @param fn {Function} Optional function to apply to each element.
 */
function hasDuplicates(arr: any, fn: any): boolean {
  const obj = Object.create(null);
  for (let i = 0, l = arr.length; i < l; i++) {
    let elem = arr[i];
    if (fn) {
      elem = fn(elem);
    }
    if (obj[elem]) {
      return true;
    }
    obj[elem] = true;
  }
  return false;
}

/**
 * Copy properties from one object to another.
 *
 * @param src {Object} The source object.
 * @param dst {Object} The destination object.
 * @param overwrite {Boolean} Whether to overwrite existing destination
 * properties. Defaults to false.
 */
function copyOwnProperties(
  src: object,
  dst: object,
  overwrite?: boolean
): object {
  const names = Object.getOwnPropertyNames(src);
  for (let i = 0, l = names.length; i < l; i++) {
    const name = names[i]!;
    if (!Object.prototype.hasOwnProperty.call(dst, name) || overwrite) {
      const descriptor = Object.getOwnPropertyDescriptor(src, name);
      Object.defineProperty(dst, name, descriptor!);
    }
  }
  return dst;
}

/**
 * Check whether a string is a valid Avro identifier.
 */
function isValidName(str: string): boolean {
  return NAME_PATTERN.test(str);
}

/**
 * Verify and return fully qualified name.
 *
 * @param name {String} Full or short name. It can be prefixed with a dot to
 * force global namespace.
 * @param namespace {String} Optional namespace.
 */
function qualify(name: string, namespace?: string): string {
  if (~name.indexOf('.')) {
    name = name.replace(/^\./, ''); // Allow absolute referencing.
  } else if (namespace) {
    name = namespace + '.' + name;
  }
  name.split('.').forEach((part: any) => {
    if (!isValidName(part)) {
      throw new Error(`invalid name: ${printJSON(name)}`);
    }
  });
  return name;
}

/**
 * Remove namespace from a name.
 *
 * @param name {String} Full or short name.
 */
function unqualify(name: string): string {
  const parts = name.split('.');
  return parts[parts.length - 1]!;
}

/**
 * Return the namespace implied by a name.
 *
 * @param name {String} Full or short name. If short, the returned namespace
 *  will be empty.
 */
function impliedNamespace(name: string): string | undefined {
  const match = /^(.*)\.[^.]+$/.exec(name);
  return match ? match[1] : undefined;
}

/**
 * Returns offset in the string of the end of JSON object (-1 if past the end).
 *
 * To keep the implementation simple, this function isn't a JSON validator. It
 * will gladly return a result for invalid JSON (which is OK since that will be
 * promptly rejected by the JSON parser). What matters is that it is guaranteed
 * to return the correct end when presented with valid JSON.
 *
 * @param str {String} Input string containing serialized JSON..
 * @param pos {Number} Starting position.
 */
function jsonEnd(str: string, pos = 0): number {
  pos = pos | 0;

  // Handle the case of a simple literal separately.
  let c = str.charAt(pos++);
  if (/[\d-]/.test(c)) {
    while (/[eE\d.+-]/.test(str.charAt(pos))) {
      pos++;
    }
    return pos;
  } else if (/true|null/.test(str.slice(pos - 1, pos + 3))) {
    return pos + 3;
  } else if (/false/.test(str.slice(pos - 1, pos + 4))) {
    return pos + 4;
  }

  // String, object, or array.
  let depth = 0;
  let literal = false;
  do {
    switch (c) {
      case '{':
      case '[':
        if (!literal) {
          depth++;
        }
        break;
      case '}':
      case ']':
        if (!literal && !--depth) {
          return pos;
        }
        break;
      case '"':
        literal = !literal;
        if (!depth && !literal) {
          return pos;
        }
        break;
      case '\\':
        pos++; // Skip the next character.
    }
  } while ((c = str.charAt(pos++)));

  return -1;
}

/** "Abstract" function to help with "subclassing". */
function abstractFunction(): never {
  throw new Error('abstract');
}

/**
 * Generator of random things.
 *
 * Inspired by: http://stackoverflow.com/a/424445/1062617
 */
class Lcg {
  readonly _max: number;
  readonly _nextInt: () => number;

  constructor(seed?: number) {
    const a = 1103515245;
    const c = 12345;
    const m = Math.pow(2, 31);
    let state = Math.floor(seed || Math.random() * (m - 1));

    this._max = m;
    this._nextInt = function (): number {
      state = (a * state + c) % m;
      return state;
    };
  }

  nextBoolean(): boolean {
    return !!(this._nextInt() % 2);
  }

  nextInt(start?: number, end?: number): number {
    if (end === undefined) {
      end = start;
      start = 0;
    }
    end = end === undefined ? this._max : end;
    return (start ?? 0) + Math.floor(this.nextFloat() * (end - (start ?? 0)));
  }

  nextFloat(start?: number, end?: number): number {
    if (end === undefined) {
      end = start;
      start = 0;
    }
    end = end === undefined ? 1 : end;
    return (start ?? 0) + ((end - (start ?? 0)) * this._nextInt()) / this._max;
  }

  nextString(len: number, flags?: string): string {
    len |= 0;
    flags = flags || 'aA';
    let mask = '';
    if (flags.indexOf('a') > -1) {
      mask += 'abcdefghijklmnopqrstuvwxyz';
    }
    if (flags.indexOf('A') > -1) {
      mask += 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';
    }
    if (flags.indexOf('#') > -1) {
      mask += '0123456789';
    }
    if (flags.indexOf('!') > -1) {
      mask += '~`!@#$%^&*()_+-={}[]:";\'<>?,./|\\';
    }
    const result = [];
    for (let i = 0; i < len; i++) {
      result.push(this.choice(mask));
    }
    return result.join('');
  }

  nextBuffer(len: number): Uint8Array<ArrayBuffer> {
    const arr = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      arr[i] = this.nextInt(256);
    }
    return arr;
  }

  choice(arr: any): any {
    const len = arr.length;
    if (!len) {
      throw new Error('choosing from empty array');
    }
    return arr[this.nextInt(len)];
  }
}

/**
 * Ordered queue which returns items consecutively.
 *
 * This is actually a heap by index, with the added requirements that elements
 * can only be retrieved consecutively.
 */
class OrderedQueue<T extends {index: number}> {
  _index: number;
  readonly _items: T[];

  constructor() {
    this._index = 0;
    this._items = [];
  }

  push(item: T): void {
    const items = this._items;
    let i = items.length | 0;
    let j;
    items.push(item);
    while (i > 0 && items[i]!.index < items[(j = (i - 1) >> 1)]!.index) {
      item = items[i]!;
      items[i] = items[j]!;
      items[j] = item;
      i = j;
    }
  }

  pop(): T | null {
    const items = this._items;
    const len = (items.length - 1) | 0;
    const first = items[0]!;
    if (!first || first.index > this._index) {
      return null;
    }
    this._index++;
    if (!len) {
      items.pop();
      return first;
    }
    items[0] = items.pop()!;
    const mid = len >> 1;
    let i = 0;
    let i1, i2, j, item, c, c1, c2;
    while (i < mid) {
      item = items[i]!;
      i1 = (i << 1) + 1;
      i2 = (i + 1) << 1;
      c1 = items[i1]!;
      c2 = items[i2]!;
      if (!c2 || c1.index <= c2.index) {
        c = c1;
        j = i1;
      } else {
        c = c2;
        j = i2;
      }
      if (c.index >= item.index) {
        break;
      }
      items[j] = item;
      items[i] = c;
      i = j;
    }
    return first;
  }
}

/**
 * Prints an object as a string; mostly used for printing objects in errors.
 * @param {object} obj The object to display.
 * @returns The object as JSON.
 */
function printJSON(obj: unknown): string {
  const seen = new Set();
  try {
    return JSON.stringify(obj, (_key, value) => {
      if (seen.has(value)) {
        return '[Circular]';
      }
      if (typeof value === 'object' && value !== null) {
        seen.add(value);
      }
      if (typeof BigInt !== 'undefined' && value instanceof BigInt) {
        return `[BigInt ${value.toString()}n]`;
      }
      return value;
    });
  } catch {
    return '[object]';
  }
}

const getHash = platform.getHash;

export {
  abstractFunction,
  binaryStringToBuffer,
  bufCompare,
  bufEqual,
  bufferToBinaryString,
  capitalize,
  compare,
  copyOwnProperties,
  getHash,
  getOption,
  hasDuplicates,
  impliedNamespace,
  isBufferLike,
  isValidName,
  jsonEnd,
  Lcg,
  objectValues,
  OrderedQueue,
  printJSON,
  qualify,
  singleIndexOf,
  Tap,
  toMap,
  unqualify,
};
