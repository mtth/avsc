import {expect} from 'vitest';

// Avro returns portable Uint8Arrays while Node fixtures use Buffers.
expect.addEqualityTesters([
  (a, b) => {
    if (a instanceof Uint8Array && b instanceof Uint8Array) {
      return Buffer.compare(a, b) === 0;
    }
    return undefined;
  },
]);
