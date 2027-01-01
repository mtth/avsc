import * as fs from 'node:fs';

import {HEADER_TYPE, MAGIC_BYTES, streams} from '../dist/streams';
import type {Schema, Type} from '../dist/types';

export * from '../dist/types';
export {streams};
export {
  type AssembleOptions,
  assembleProtocol,
  type Protocol,
  type ReaderOptions,
  readProtocol,
  readSchema,
} from '../dist/idl';

export interface FileHeaderOptions {
  decode?: boolean;
  size?: number;
}

export interface RawFileHeader {
  magic: Uint8Array;
  meta: Record<string, Uint8Array>;
  sync: Uint8Array;
}

export interface FileHeader {
  magic: Uint8Array;
  meta: {
    'avro.schema': Schema;
    'avro.codec'?: string;
    [key: string]: Schema | Uint8Array | undefined;
  };
  sync: Uint8Array;
}

const DECODER = new TextDecoder();

/** Extract a container file's header synchronously. */
export function extractFileHeader(
  path: string,
  opts: FileHeaderOptions & {decode: false}
): RawFileHeader | null;
export function extractFileHeader(
  path: string,
  opts?: FileHeaderOptions & {decode?: true}
): FileHeader | null;
export function extractFileHeader(
  path: string,
  opts?: FileHeaderOptions
): FileHeader | RawFileHeader | null;
export function extractFileHeader(
  path: string,
  opts?: FileHeaderOptions
): FileHeader | RawFileHeader | null {
  const decode = opts?.decode === undefined ? true : !!opts.decode;
  let buf: Buffer = Buffer.alloc(Math.max(opts?.size || 4096, 4));
  const fd = fs.openSync(path, 'r');

  try {
    let pos = fs.readSync(fd, buf);
    if (pos < 4 || !buf.subarray(0, 4).equals(MAGIC_BYTES)) {
      return null;
    }

    let header: RawFileHeader;
    while (true) {
      const result = HEADER_TYPE.binaryDecodeAt(buf.subarray(0, pos));
      if (result.value !== undefined) {
        header = result.value;
        break;
      }
      if (pos === buf.length) {
        const larger = Buffer.alloc(2 * pos);
        larger.set(buf);
        buf = larger;
      }
      const n = fs.readSync(fd, buf, pos, buf.length - pos, null);
      if (!n) {
        throw new Error('invalid header');
      }
      pos += n;
    }
    if (decode !== false) {
      const meta: FileHeader['meta'] = {
        ...header.meta,
        'avro.schema': JSON.parse(
          DECODER.decode(header.meta['avro.schema'])
        ) as Schema,
      };
      if (header.meta['avro.codec'] !== undefined) {
        meta['avro.codec'] = DECODER.decode(header.meta['avro.codec']);
      }
      return Object.assign(header, {meta});
    }
    return header;
  } finally {
    fs.closeSync(fd);
  }
}

/** Readable stream of records from a local Avro file. */
export function createFileDecoder(
  path: string,
  opts?: streams.BlockDecoderOptions
): streams.BlockDecoder {
  return fs.createReadStream(path).pipe(new streams.BlockDecoder(opts));
}

/** Writable stream of records to a local Avro file. */
export function createFileEncoder(
  path: string,
  schema: Schema<Type>,
  opts?: streams.BlockEncoderOptions
): streams.BlockEncoder {
  const encoder = new streams.BlockEncoder(schema, opts);
  encoder.pipe(fs.createWriteStream(path).setDefaultEncoding('binary'));
  return encoder;
}
