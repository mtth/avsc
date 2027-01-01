import type {Schema} from '#types';

import * as files from './files';
import {Tokenizer} from './tokenizer';

export {Tokenizer};
export type {ImportHook} from './files';

interface Attributes {
  readonly [key: string]: unknown;
  readonly doc?: string;
  readonly namespace?: string;
}

export interface Protocol extends Attributes {
  readonly protocol?: string;
  readonly types?: ReadonlyArray<Schema>;
  readonly messages?: Readonly<Record<string, Message>>;
}

export interface Message extends Attributes {
  readonly request: ReadonlyArray<Field>;
  readonly response: Schema;
  readonly errors?: ReadonlyArray<Schema>;
  readonly 'one-way'?: boolean;
}

interface Field extends Attributes {
  readonly name: string;
  readonly type: Schema;
  readonly default?: unknown;
}

interface TypeRef extends Attributes {
  readonly type: string;
}

export interface ReaderOptions {
  readonly ackVoidMessages?: boolean;
  readonly delimitedCollections?: boolean;
  readonly typeRefs?: Readonly<Record<string, TypeRef>>;
}

export interface AssembleOptions extends ReaderOptions {
  readonly importHook?: files.ImportHook;
}

interface Import {
  readonly name: string;
  readonly kind: string;
}

type Mutable<T> = {-readonly [K in keyof T]: T[K]};

class ProtocolBuilder {
  readonly protocol: Mutable<Protocol> & {types?: Schema[]} = {};
  readonly imports: Import[] = [];
  private readonly _messages = new Map<string, Message>();

  addMessage(name: string, message: Message): void {
    if (this._messages.has(name)) {
      throw new Error(`duplicate message: ${name}`);
    }
    this._messages.set(name, message);
  }

  mergeImport(imported: Protocol): void {
    const {protocol} = this;
    const schemas = imported.types ?? [];
    for (let i = schemas.length - 1; i >= 0; i--) {
      const schema = schemas[i]!;
      if (!protocol.types) {
        protocol.types = [];
      }
      if (typeof schema === 'object' && !('namespace' in schema)) {
        Object.assign(schema, {namespace: protocolNamespace(imported) || ''});
      }
      protocol.types.unshift(schema);
    }
    for (const [name, message] of Object.entries(imported.messages ?? {})) {
      this.addMessage(name, message);
    }
  }

  build(): Protocol {
    if (this._messages.size) {
      this.protocol.messages = Object.fromEntries(this._messages);
    }
    return this.protocol;
  }
}

type MessageBuilder = Mutable<Message> & {request: Field[]; errors?: Schema[]};

type Callback = (err: Error | null, protocol?: Protocol) => void;

const TYPE_REFS = new Map<string, TypeRef>([
  ['date', {type: 'int', logicalType: 'date'}],
  ['decimal', {type: 'bytes', logicalType: 'decimal'}],
  ['local_timestamp_ms', {type: 'long', logicalType: 'local-timestamp-millis'}],
  ['time_ms', {type: 'long', logicalType: 'time-millis'}],
  ['timestamp_ms', {type: 'long', logicalType: 'timestamp-millis'}],
  ['uuid', {type: 'string', logicalType: 'uuid'}],
]);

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
      // An empty namespace prevents inheritance from the enclosing protocol.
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
        // Import hooks can omit the payload to skip duplicate imports.
        cb(null);
        return;
      }
      const {contents: str, path: fpath} = payload;
      let builder: ProtocolBuilder;
      try {
        const reader = new Reader(str, opts);
        builder = reader.readProtocol();
      } catch (err) {
        cb(Object.assign(err as Error, {path: fpath}));
        return;
      }
      fetchImports(builder, fpath, cb);
    });
  }

  function fetchImports(
    builder: ProtocolBuilder,
    fpath: string,
    cb: Callback
  ): void {
    const importedProtocols: Protocol[] = [];
    next();

    function next(): void {
      const info = builder.imports.shift();
      if (!info) {
        // Prepend imports in reverse to preserve declaration order.
        importedProtocols.reverse();
        try {
          importedProtocols.forEach((imported) => {
            builder.mergeImport(imported);
          });
        } catch (err) {
          cb(err as Error);
          return;
        }
        cb(null, builder.build());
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
}

// Try JSON, then IDL. Fall back to the input text.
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
    // Keep 'null' as an Avro type name.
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
  const builder = reader.readProtocol();
  if (builder.imports.length) {
    // Resolving imports requires a file path.
    throw new Error('unresolvable import');
  }
  return builder.build();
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
  private readonly _typeRefs: ReadonlyMap<string, TypeRef>;

  constructor(str: string, opts: ReaderOptions = {}) {
    this._tk = new Tokenizer(str);
    this._ackVoidMessages = !!opts.ackVoidMessages;
    this._implicitTags = !opts.delimitedCollections;
    this._typeRefs = opts.typeRefs
      ? new Map(Object.entries(opts.typeRefs))
      : TYPE_REFS;
  }

  readSchema(): Schema {
    const doc = this._readJavadoc();
    const schema = this._readType(doc === undefined ? {} : {doc}, true);
    this._tk.next({id: '(eof)'});
    return schema;
  }

  readProtocol(): ProtocolBuilder {
    const tk = this._tk;
    const builder = new ProtocolBuilder();
    const {protocol: protocolSchema, imports} = builder;
    const types: Schema[] = [];
    this._readImports(imports);
    const protocolJavadoc = this._readJavadoc();
    if (protocolJavadoc !== undefined) {
      protocolSchema.doc = protocolJavadoc;
    }
    this._readAnnotations(protocolSchema);
    tk.next({val: 'protocol'});
    if (!tk.next({val: '{', silent: true})) {
      protocolSchema.protocol = tk.next({id: 'name'}).val;
      tk.next({val: '{'});
    }

    while (!tk.next({val: '}', silent: true})) {
      if (!this._readImports(imports)) {
        const javadoc = this._readJavadoc();
        let typeSchema = this._readType({}, true);
        const numImports = this._readImports(imports, true);

        // An intervening import rules out a message declaration.
        const pos = tk.pos;
        const message = numImports ? undefined : this._readMessage(typeSchema);
        if (message) {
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
          builder.addMessage(message.name, message.schema);
        } else {
          if (javadoc) {
            if (typeof typeSchema === 'string') {
              typeSchema = documentedReference(typeSchema, javadoc);
            } else if (!('doc' in typeSchema) || typeSchema.doc === undefined) {
              Object.assign(typeSchema, {doc: javadoc});
            }
          }
          types.push(typeSchema);
          // Rewind and consume the optional trailing semicolon.
          tk.pos = pos;
          tk.next({val: ';', silent: true});
        }
      }
    }
    tk.next({id: '(eof)'});
    if (types.length) {
      protocolSchema.types = types;
    }
    return builder;
  }

  private _readAnnotations(schema: Mutable<Attributes>): void {
    const tk = this._tk;
    while (tk.next({val: '@', silent: true})) {
      // Annotation names can span multiple tokens.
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
  ): {readonly name: string; readonly schema: MessageBuilder} | undefined {
    const tk = this._tk;
    const schema: MessageBuilder = {request: [], response: responseSchema};
    this._readAnnotations(schema);
    const name = tk.next().val;
    if (name === undefined || tk.next().val !== '(') {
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
    const schema: Mutable<Field> = {type: this._readType(), name: ''};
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

  private _readType(schema: Mutable<Attributes> = {}, top = false): Schema {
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
        const ref = this._typeRefs.get(type);
        if (ref) {
          schema = {...ref, ...schema, type: ref.type};
        }
        return (
          Object.keys(schema).length > 1 ? schema : schema.type
        ) as Schema;
      }
    }
  }

  private _readFixed(schema: Mutable<Attributes>): Schema {
    const tk = this._tk;
    if (!tk.next({val: '(', silent: true})) {
      schema.name = tk.next({id: 'name'}).val;
      tk.next({val: '('});
    }
    const size = parseInt(tk.next({id: 'number'}).val, 10);
    tk.next({val: ')'});
    return {...schema, type: 'fixed', size};
  }

  private _readMap(schema: Mutable<Attributes>): Schema {
    const tk = this._tk;
    // Angle brackets are optional by default but must be paired.
    const silent = this._implicitTags;
    const implicitTags = tk.next({val: '<', silent}) === undefined;
    const values = this._readType();
    tk.next({val: '>', silent: implicitTags});
    return {...schema, type: 'map', values};
  }

  private _readArray(schema: Mutable<Attributes>): Schema {
    const tk = this._tk;
    const silent = this._implicitTags;
    const implicitTags = tk.next({val: '<', silent}) === undefined;
    const items = this._readType();
    tk.next({val: '>', silent: implicitTags});
    return {...schema, type: 'array', items};
  }

  private _readEnum(schema: Mutable<Attributes>, top: boolean): Schema {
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
    // Only top-level enums can declare a default.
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

  private _readRecord(
    schema: Mutable<Attributes>,
    type: 'error' | 'record'
  ): Schema {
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
        // A message can be named 'import'.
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

function protocolNamespace(protocol: Protocol): string | undefined {
  if (protocol.namespace) {
    return protocol.namespace;
  }
  const match = /^(.*)\.[^.]+$/.exec(protocol.protocol ?? '');
  return match ? match[1] : undefined;
}
