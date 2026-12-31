// Note: These typings are incomplete (https://github.com/mtth/avsc/pull/134).

// TODO: Wherever the type is just `any`, it was probably generated
// automatically. Either finish documenting the type signature or document why
// `any` is appropriate.

import * as stream from 'stream';

import {Schema, SchemaInput, Type} from '../packages/types/dist/index';
export * from '../packages/types/dist/index';

type Callback<V, Err = any> = (err: Err | null, value?: V) => void;

type Codec = (buffer: Uint8Array, callback: Callback<Uint8Array>) => void;

interface CodecOptions {
  [name: string]: Codec;
}

interface DecoderOptions {
  noDecode: boolean;
  readerSchema: SchemaInput;
  codecs: CodecOptions;
  parseHook: (schema: Schema) => Type;
}

interface EncoderOptions {
  blockSize: number;
  codec: string;
  codecs: CodecOptions;
  writeHeader: boolean | 'always' | 'never' | 'auto';
  syncMarker: Uint8Array;
}

interface ImportHookPayload {
  path: string;
  type: 'idl' | 'protocol' | 'schema';
}

interface AssembleOptions {
  importHook: (params: ImportHookPayload, callback: Callback<object>) => void;
}

//exported functions

export function assembleProtocol(
  filePath: string,
  opts: Partial<AssembleOptions>,
  callback: Callback<object>
): void;
export function assembleProtocol(
  filePath: string,
  callback: Callback<object>
): void;
export function createFileDecoder(
  fileName: string,
  opts?: Partial<DecoderOptions>
): streams.BlockDecoder;
export function createFileEncoder(
  filePath: string,
  schema: SchemaInput,
  opts?: Partial<EncoderOptions>
): streams.BlockEncoder;
export function extractFileHeader(filePath: string, options?: any): any;
export function parse(schemaOrProtocolIdl: string, options?: any): any; // TODO protocol literal or Type
export function readProtocol(
  protocolIdl: string,
  options?: Partial<DecoderOptions>
): any;
export function readSchema(
  schemaIdl: string,
  options?: Partial<DecoderOptions>
): Schema;

export namespace streams {
  function __setMaxBlockCount(limit: number): void;

  class BlockDecoder extends stream.Duplex {
    constructor(opts?: Partial<DecoderOptions>);
    static defaultCodecs(): CodecOptions;

    //should add meta-data listener, but regrettably that requires all other events to be repeated
    //here, or else they won't show up in code-completion. To avoid clutter, the meta-data event
    //is therefore omitted from this stream.
  }

  class BlockEncoder extends stream.Duplex {
    constructor(schema: SchemaInput, opts?: Partial<EncoderOptions>);
    static defaultCodecs(): CodecOptions;
  }

  class RawDecoder extends stream.Duplex {
    constructor(schema: SchemaInput, opts?: {decode?: boolean});
  }

  class RawEncoder extends stream.Duplex {
    constructor(schema: SchemaInput, opts?: {batchSize?: number});
  }
}
