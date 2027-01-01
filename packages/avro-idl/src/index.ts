import type {Schema} from '#types';

import * as files from './files';
import {Tokenizer} from './tokenizer';
import {copyOwnProperties} from './utils';

export {Tokenizer};
export type {ImportHook} from './files';

interface Attributes {
  [key: string]: unknown;
  doc?: string;
  namespace?: string;
}

export interface Protocol extends Attributes {
  protocol?: string;
  types?: Schema[];
  messages?: Record<string, Message>;
}

export interface Message extends Attributes {
  request: Field[];
  response: Schema;
  errors?: Schema[];
  'one-way'?: boolean;
}

interface Field extends Attributes {
  name: string;
  type: Schema;
  default?: unknown;
}

export interface ReaderOptions {
  ackVoidMessages?: boolean;
  delimitedCollections?: boolean;
  typeRefs?: Record<string, Attributes & {type: string}>;
}

export interface AssembleOptions extends ReaderOptions {
  importHook?: files.ImportHook;
}

interface Import {
  name: string;
  kind: string;
}

type Callback = (err: Error | null, protocol?: Protocol) => void;

// Default type references defined by Avro.
const TYPE_REFS = {
  date: {type: 'int', logicalType: 'date'},
  decimal: {type: 'bytes', logicalType: 'decimal'},
  time_ms: {type: 'long', logicalType: 'time-millis'},
  timestamp_ms: {type: 'long', logicalType: 'timestamp-millis'},
};

/** Assemble an IDL file into a decoded protocol. */
export function assembleProtocol(fpath: string, callback: Callback): void;
export function assembleProtocol(
  fpath: string,
  options: AssembleOptions | undefined,
  callback: Callback
): void;
export function assembleProtocol(
  fpath: string,
  options: AssembleOptions | Callback | undefined,
  callback?: Callback
): void {
  const opts = typeof options === 'function' ? {} : (options ?? {});
  const cb = typeof options === 'function' ? options : callback!;
  const importHook = opts.importHook ?? files.createImportHook();
  importFile(fpath, '', (err, protocol) => {
    if (err) {
      cb(err);
      return;
    }
    if (!protocol) {
      cb(new Error('empty root import'));
      return;
    }
    const schemas = protocol.types;
    if (schemas) {
      // Strip redundant namespaces from types before returning the protocol.
      // Note that we keep empty (`''`) nested namespaces when the outer one is
      // non-empty. This allows figuring out whether unqualified imported names
      // should be qualified by the protocol's namespace: they should if their
      // namespace is `undefined` and should not if it is empty.
      const namespace = protocolNamespace(protocol) || '';
      schemas.forEach((schema) => {
        if (
          typeof schema === 'object' &&
          'namespace' in schema &&
          schema.namespace === namespace
        ) {
          Reflect.deleteProperty(schema, 'namespace');
        }
      });
    }
    cb(null, protocol);
  });

  function importFile(fpath: string, importerPath: string, cb: Callback): void {
    importHook({path: fpath, importerPath, kind: 'idl'}, (err, payload) => {
      if (err) {
        cb(err);
        return;
      }
      if (!payload) {
        // This signals an already imported file by the default import hooks.
        // Implementors who wish to disallow duplicate imports should provide a
        // custom hook which throws an error when a duplicate is detected.
        cb(null);
        return;
      }
      const {contents: str, path: fpath} = payload;
      let obj;
      try {
        const reader = new Reader(str, opts);
        obj = reader.readProtocol();
      } catch (err) {
        cb(Object.assign(err as Error, {path: fpath}));
        return;
      }
      fetchImports(obj.protocol, obj.imports, fpath, cb);
    });
  }

  function fetchImports(
    protocol: Protocol,
    imports: Import[],
    fpath: string,
    cb: Callback
  ): void {
    const importedProtocols: Protocol[] = [];
    next();

    function next(): void {
      const info = imports.shift();
      if (!info) {
        // We are done with this file. We prepend all imported types to this
        // file's and we can return the final result.
        importedProtocols.reverse();
        try {
          importedProtocols.forEach((imported) => {
            mergeImport(protocol, imported);
          });
        } catch (err) {
          cb(err as Error);
          return;
        }
        cb(null, protocol);
        return;
      }
      if (info.kind === 'idl') {
        importFile(info.name, fpath, (err, imported) => {
          if (err) {
            cb(err);
            return;
          }
          if (imported) {
            importedProtocols.push(imported);
          }
          next();
        });
      } else {
        // We are importing a protocol or schema file.
        importHook(
          {
            path: info.name,
            importerPath: fpath,
            kind: info.kind,
          },
          (err, payload) => {
            if (err) {
              cb(err);
              return;
            }
            switch (info.kind) {
              case 'protocol':
              case 'schema': {
                if (!payload) {
                  // Skip duplicate import (see related comment above).
                  next();
                  return;
                }
                let obj;
                try {
                  obj = JSON.parse(payload.contents);
                } catch (err) {
                  cb(Object.assign(err as Error, {path: payload.path}));
                  return;
                }
                const imported = info.kind === 'schema' ? {types: [obj]} : obj;
                importedProtocols.push(imported);
                next();
                return;
              }
              default:
                cb(new Error(`invalid import kind: ${info.kind}`));
            }
          }
        );
      }
    }
  }

  function mergeImport(protocol: Protocol, imported: Protocol): void {
    // Merge first the types (where we don't need to check for duplicates
    // since instantiating the service will take care of it), then the messages
    // (where we need to, as duplicates will overwrite each other).
    const schemas = imported.types || [];
    schemas.reverse();
    schemas.forEach((schema) => {
      if (!protocol.types) {
        protocol.types = [];
      }
      // Ensure the imported protocol's namespace is inherited correctly (it
      // might be different from the current one).
      if (typeof schema === 'object' && !('namespace' in schema)) {
        Object.assign(schema, {namespace: protocolNamespace(imported) || ''});
      }
      protocol.types.unshift(schema);
    });
    Object.entries(imported.messages || {}).forEach(([name, message]) => {
      if (!protocol.messages) {
        protocol.messages = {};
      }
      if (protocol.messages[name]) {
        throw new Error(`duplicate message: ${name}`);
      }
      protocol.messages[name] = message;
    });
  }
}

// Parsing functions.

/**
 * Convenience function to parse multiple inputs into protocols and schemas.
 *
 * It should cover most basic use-cases but has a few limitations:
 *
 * + It doesn't allow passing options to the parsing step.
 * + The protocol/type inference logic can be deceived.
 *
 * The parsing logic is as follows:
 *
 * + If `str` contains `/` and is a path
 *   to an existing file, it will first be read as JSON, then as an IDL
 *   specification if JSON parsing failed. If either succeeds, the result is
 *   returned, otherwise the next steps are run using the file's content
 *   instead of the input path.
 * + If `str` is a valid JSON string, it is parsed then returned.
 * + If `str` is a valid IDL protocol specification, it is parsed and returned
 *   if no imports are present (and an error is thrown if there are any
 *   imports).
 * + If `str` is a valid IDL type specification, it is parsed and returned.
 * + If neither of the above cases apply, `str` is returned.
 */
export function read(str: string): unknown {
  let schema: unknown;
  const contents = files.tryReadFileSync(str);

  if (contents === null) {
    schema = str;
  } else {
    try {
      return JSON.parse(contents);
    } catch {
      const opts = {importHook: files.createSyncImportHook()};
      assembleProtocol(str, opts, (err, protocolSchema) => {
        schema = err ? contents : protocolSchema;
      });
    }
  }
  if (typeof schema != 'string' || schema === 'null') {
    // This last predicate is to allow `read('null')` to work similarly to
    // `read('int')` and other primitives (null needs to be handled separately
    // since it is also a valid JSON identifier).
    return schema;
  }
  try {
    return JSON.parse(schema);
  } catch {
    try {
      return readProtocol(schema);
    } catch {
      try {
        return readSchema(schema);
      } catch {
        return schema;
      }
    }
  }
}

export function readProtocol(str: string, opts?: ReaderOptions): Protocol {
  const reader = new Reader(str, opts);
  const protocol = reader.readProtocol();
  if (protocol.imports.length) {
    // Imports can only be resolved when the IDL file is provided via its
    // path, we fail rather than silently ignore imports.
    throw new Error('unresolvable import');
  }
  return protocol.protocol;
}

export function readSchema(str: string, opts?: ReaderOptions): Schema {
  const reader = new Reader(str, opts);
  return reader.readSchema();
}

// IDL permits annotations on references as well as primitive types.
function documentedReference(type: string, doc: string): Schema {
  const schema = {type, doc};
  return schema as Schema;
}

class Reader {
  private readonly _tk: Tokenizer;
  private readonly _ackVoidMessages: boolean;
  private readonly _implicitTags: boolean;
  private readonly _typeRefs: NonNullable<ReaderOptions['typeRefs']>;

  constructor(str: string, opts: ReaderOptions = {}) {
    this._tk = new Tokenizer(str);
    this._ackVoidMessages = !!opts.ackVoidMessages;
    this._implicitTags = !opts.delimitedCollections;
    this._typeRefs = opts.typeRefs || TYPE_REFS;
  }

  readSchema(): Schema {
    const doc = this._readJavadoc();
    const schema = this._readType(doc === undefined ? {} : {doc}, true);
    this._tk.next({id: '(eof)'}); // Check that we have read everything.
    return schema;
  }

  readProtocol(): {protocol: Protocol; imports: Import[]} {
    const tk = this._tk;
    const imports: Import[] = [];
    const types: Schema[] = [];
    const messages: Record<string, Message> = {};

    // Outer declarations (outside of the protocol block).
    this._readImports(imports);
    const protocolSchema: Protocol = {};
    const protocolJavadoc = this._readJavadoc();
    if (protocolJavadoc !== undefined) {
      protocolSchema.doc = protocolJavadoc;
    }
    this._readAnnotations(protocolSchema);
    tk.next({val: 'protocol'});
    if (!tk.next({val: '{', silent: true})) {
      // Named protocol.
      protocolSchema.protocol = tk.next({id: 'name'}).val;
      tk.next({val: '{'});
    }

    // Inner declarations.
    while (!tk.next({val: '}', silent: true})) {
      if (!this._readImports(imports)) {
        const javadoc = this._readJavadoc();
        let typeSchema = this._readType({}, true);
        const numImports = this._readImports(imports, true);

        // We mark our position and try to parse a message from here.
        const pos = tk.pos;
        const message = numImports ? undefined : this._readMessage(typeSchema);
        if (message) {
          // Note that if any imports were found, we cannot be parsing a
          // message.
          if (javadoc !== undefined && message.schema.doc === undefined) {
            message.schema.doc = javadoc;
          }
          const {response} = message.schema;
          if (
            response === 'void' ||
            (typeof response === 'object' &&
              'type' in response &&
              (response.type as string) === 'void')
          ) {
            message.schema.response =
              response === 'void' ? 'null' : {...response, type: 'null'};
            if (!this._ackVoidMessages && !message.schema.errors) {
              message.schema['one-way'] = true;
            }
          }
          if (messages[message.name]) {
            // We have to do this check here otherwise the duplicate will be
            // overwritten (and service instantiation won't be able to catch
            // it).
            throw new Error(`duplicate message: ${message.name}`);
          }
          messages[message.name] = message.schema;
        } else {
          // This was a standalone type definition.
          if (javadoc) {
            if (typeof typeSchema === 'string') {
              typeSchema = documentedReference(typeSchema, javadoc);
            } else if (!('doc' in typeSchema) || typeSchema.doc === undefined) {
              Object.assign(typeSchema, {doc: javadoc});
            }
          }
          types.push(typeSchema);
          // We backtrack until just before the type's type name and swallow an
          // eventual semi-colon (to make type declarations more consistent).
          tk.pos = pos;
          tk.next({val: ';', silent: true});
        }
      }
    }
    tk.next({id: '(eof)'});
    if (types.length) {
      protocolSchema.types = types;
    }
    if (Object.keys(messages).length) {
      protocolSchema.messages = messages;
    }
    return {protocol: protocolSchema, imports};
  }

  private _readAnnotations(schema: Attributes): void {
    const tk = this._tk;
    while (tk.next({val: '@', silent: true})) {
      // Annotations are allowed to have names which aren't valid Avro names,
      // we must advance until we hit the first left parenthesis.
      const parts = [];
      while (!tk.next({val: '(', silent: true})) {
        const token = tk.next();
        if (token.id === '(eof)') {
          throw tk.error('unterminated annotation', token);
        }
        parts.push(token.val);
      }
      schema[parts.join('')] = tk.next({id: 'json'}).val;
      tk.next({val: ')'});
    }
  }

  private _readMessage(
    responseSchema: Schema
  ): {name: string; schema: Message} | undefined {
    const tk = this._tk;
    const schema: Message = {request: [], response: responseSchema};
    this._readAnnotations(schema);
    const name = tk.next().val;
    if (name === undefined || tk.next().val !== '(') {
      // This isn't a message.
      return undefined;
    }
    if (!tk.next({val: ')', silent: true})) {
      do {
        schema.request.push(this._readField());
      } while (!tk.next({val: ')', silent: true}) && tk.next({val: ','}));
    }
    const token = tk.next();
    switch (token.val) {
      case 'throws':
        // It doesn't seem like the IDL is explicit about which syntax to used
        // for multiple errors. We will assume a comma-separated list.
        schema.errors = [];
        do {
          schema.errors.push(this._readType());
        } while (!tk.next({val: ';', silent: true}) && tk.next({val: ','}));
        break;
      case 'oneway':
        schema['one-way'] = true;
        tk.next({val: ';'});
        break;
      case ';':
        break;
      default:
        throw tk.error('invalid message suffix', token);
    }
    return {name, schema};
  }

  private _readJavadoc(): string | undefined {
    const token = this._tk.next({
      id: 'javadoc',
      emitJavadoc: true,
      silent: true,
    });
    return token?.val;
  }

  private _readField(): Field {
    const tk = this._tk;
    const javadoc = this._readJavadoc();
    const schema: Field = {type: this._readType(), name: ''};
    if (javadoc !== undefined && schema.doc === undefined) {
      schema.doc = javadoc;
    }
    const isOptional = tk.next({id: 'operator', val: '?', silent: true});
    this._readAnnotations(schema);
    schema.name = tk.next({id: 'name'}).val;
    if (tk.next({val: '=', silent: true})) {
      schema['default'] = tk.next({id: 'json'}).val;
    }
    if (isOptional) {
      schema.type =
        'default' in schema && schema.default !== null
          ? [schema.type, 'null']
          : ['null', schema.type];
    }
    return schema;
  }

  private _readType(schema: Attributes = {}, top = false): Schema {
    this._readAnnotations(schema);
    const type = this._tk.next({id: 'name'}).val;
    schema.type = type;
    switch (type) {
      case 'record':
      case 'error':
        return this._readRecord(schema, type);
      case 'fixed':
        return this._readFixed(schema);
      case 'enum':
        return this._readEnum(schema, top);
      case 'map':
        return this._readMap(schema);
      case 'array':
        return this._readArray(schema);
      case 'union':
        if (Object.keys(schema).length > 1) {
          throw new Error('union annotations are not supported');
        }
        return this._readUnion();
      default: {
        // Reference.
        const ref = this._typeRefs[type];
        if (ref) {
          delete schema.type; // Always overwrite the type.
          copyOwnProperties(ref, schema);
        }
        return (
          Object.keys(schema).length > 1 ? schema : schema.type
        ) as Schema;
      }
    }
  }

  private _readFixed(schema: Attributes): Schema {
    const tk = this._tk;
    if (!tk.next({val: '(', silent: true})) {
      schema.name = tk.next({id: 'name'}).val;
      tk.next({val: '('});
    }
    const size = parseInt(tk.next({id: 'number'}).val, 10);
    tk.next({val: ')'});
    return {...schema, type: 'fixed', size};
  }

  private _readMap(schema: Attributes): Schema {
    const tk = this._tk;
    // Brackets are unwieldy when declaring inline types. We allow for them to
    // be omitted (but we keep the consistency that if the entry bracket is
    // present, the exit one must be as well). Note that this is non-standard.
    const silent = this._implicitTags;
    const implicitTags = tk.next({val: '<', silent}) === undefined;
    const values = this._readType();
    tk.next({val: '>', silent: implicitTags});
    return {...schema, type: 'map', values};
  }

  private _readArray(schema: Attributes): Schema {
    const tk = this._tk;
    const silent = this._implicitTags;
    const implicitTags = tk.next({val: '<', silent}) === undefined;
    const items = this._readType();
    tk.next({val: '>', silent: implicitTags});
    return {...schema, type: 'array', items};
  }

  private _readEnum(schema: Attributes, top: boolean): Schema {
    const tk = this._tk;
    if (!tk.next({val: '{', silent: true})) {
      schema.name = tk.next({id: 'name'}).val;
      tk.next({val: '{'});
    }
    const symbols: string[] = [];

    do {
      const token = tk.next();
      if (token.val === undefined) {
        throw tk.error('expected enum symbol', token);
      }
      symbols.push(token.val);
    } while (!tk.next({val: '}', silent: true}) && tk.next({val: ','}));
    // To avoid confusing syntax, reader enums (i.e. enums with a default value)
    // can only be defined top-level.
    if (top && tk.next({val: '=', silent: true})) {
      schema.default = tk.next().val;
      tk.next({val: ';'});
    }
    return {...schema, type: 'enum', symbols};
  }

  private _readUnion(): Schema[] {
    const tk = this._tk;
    const arr: Schema[] = [];
    tk.next({val: '{'});
    do {
      arr.push(this._readType());
    } while (!tk.next({val: '}', silent: true}) && tk.next({val: ','}));
    return arr;
  }

  private _readRecord(schema: Attributes, type: 'error' | 'record'): Schema {
    const tk = this._tk;
    if (!tk.next({val: '{', silent: true})) {
      schema.name = tk.next({id: 'name'}).val;
      tk.next({val: '{'});
    }
    const fields: Field[] = [];

    while (!tk.next({val: '}', silent: true})) {
      fields.push(this._readField());
      tk.next({val: ';'});
    }
    return {...schema, type, fields};
  }

  private _readImports(imports: Import[], maybeMessage = false): number {
    const tk = this._tk;
    let numImports = 0;
    const pos = tk.pos;
    while (tk.next({val: 'import', silent: true})) {
      if (!numImports && maybeMessage && tk.next({val: '(', silent: true})) {
        // This will happen if a message is named import.
        tk.pos = pos;
        return 0;
      }
      const kind = tk.next({id: 'name'}).val;
      const fname = JSON.parse(tk.next({id: 'string'}).val);
      tk.next({val: ';'});
      imports.push({kind, name: fname});
      numImports++;
    }
    return numImports;
  }
}

/** Returns the namespace generated by a protocol. */
function protocolNamespace(protocol: Protocol): string | undefined {
  if (protocol.namespace) {
    return protocol.namespace;
  }
  const match = /^(.*)\.[^.]+$/.exec(protocol.protocol ?? '');
  return match ? match[1] : undefined;
}
