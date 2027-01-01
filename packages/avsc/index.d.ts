// Note: These typings are incomplete (https://github.com/mtth/avsc/pull/134).

// TODO: Wherever the type is just `any`, it was probably generated
// automatically. Either finish documenting the type signature or document why
// `any` is appropriate.

import {streams} from '../avro-streams/dist/index';
export {streams};

import {Schema, Type} from '../avro-types/dist/index';
export {
  type AssembleOptions,
  assembleProtocol,
  type Protocol,
  type ReaderOptions,
  readProtocol,
  readSchema,
} from '../avro-idl/dist/index';
export * from '../avro-types/dist/index';

export function createFileDecoder(
  fileName: string,
  opts?: streams.BlockDecoderOptions
): streams.BlockDecoder;
export function createFileEncoder(
  filePath: string,
  schema: Schema<Type>,
  opts?: streams.BlockEncoderOptions
): streams.BlockEncoder;
export function extractFileHeader(filePath: string, options?: any): any;
