import {createHash} from 'node:crypto';

export function getHash(data: string, algorithm?: string): Uint8Array {
  const buf = createHash(algorithm || 'md5')
    .update(data)
    .digest();
  return new Uint8Array(buf.buffer, buf.byteOffset, buf.length);
}
