// Note: These typings are incomplete (https://github.com/mtth/avsc/pull/134).

// TODO: Wherever the type is just `any`, it was probably generated
// automatically. Either finish documenting the type signature or document why
// `any` is appropriate.

import {streams} from '../avro-streams/dist/index';
export {streams};

import {Schema, Type} from '../avro-types/dist/index';
export * from '../avro-types/dist/index';

type Callback<V, Err = any> = (err: Err | null, value?: V) => void;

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
  opts?: streams.BlockDecoderOptions
): streams.BlockDecoder;
export function createFileEncoder(
  filePath: string,
  schema: Schema<Type>,
  opts?: streams.BlockEncoderOptions
): streams.BlockEncoder;
export function extractFileHeader(filePath: string, options?: any): any;
export function parse(schemaOrProtocolIdl: string, options?: any): any; // TODO protocol literal or Type
export function readProtocol(
  protocolIdl: string,
  options?: streams.BlockDecoderOptions
): any;
export function readSchema(
  schemaIdl: string,
  options?: streams.BlockDecoderOptions
): Schema;
