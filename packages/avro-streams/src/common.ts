import {parseType} from '#types';

export interface Header {
  magic: Uint8Array;
  meta: Record<string, Uint8Array>;
  sync: Uint8Array;
}

const OPTS = {namespace: 'org.apache.avro.file', registry: {}};

export const LONG_TYPE = parseType<number>('long', OPTS);

export const MAP_BYTES_TYPE = parseType({type: 'map', values: 'bytes'}, OPTS);

export const HEADER_TYPE = parseType<Header>(
  {
    name: 'Header',
    type: 'record',
    fields: [
      {name: 'magic', type: {type: 'fixed', name: 'Magic', size: 4}},
      {name: 'meta', type: MAP_BYTES_TYPE},
      {name: 'sync', type: {type: 'fixed', name: 'Sync', size: 16}},
    ],
  },
  OPTS
);

export const BLOCK_TYPE = parseType<{
  count: number;
  data: Uint8Array;
  sync: Uint8Array;
}>(
  {
    name: 'Block',
    type: 'record',
    fields: [
      {name: 'count', type: 'long'},
      {name: 'data', type: 'bytes'},
      {name: 'sync', type: 'Sync'},
    ],
  },
  OPTS
);

// First 4 bytes of an Avro object container file.
export const MAGIC_BYTES = new TextEncoder().encode('Obj\x01');

// Codecs may complete out of order. Only release consecutive blocks.
export class OrderedQueue<T extends {index: number}> {
  private _index = 0;
  private readonly _items = new Map<number, T>();

  push(item: T): void {
    this._items.set(item.index, item);
  }

  pop(): T | null {
    const item = this._items.get(this._index);
    if (!item) {
      return null;
    }
    this._items.delete(this._index++);
    return item;
  }
}
