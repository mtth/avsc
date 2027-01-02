// TODO: Make it easier to implement custom types. This will likely require
// exposing the `Tap` object, perhaps under another name. Probably worth a
// major release.
// TODO: Allow configuring when to write the size when writing arrays and maps,
// and customizing their block size.
// TODO: Code-generate `compare` and `clone` record and union methods.

'use strict';

/**
 * This module defines all Avro data types and their serialization logic.
 *
 */

import {Tap} from './binary';
import {child, context, logical} from './context';
import type {
  JsonEncodeOptions,
  ParseTypeOptions,
  Schema,
  SchemaOptions,
  Type,
  ValidationOptions,
} from './interfaces';
import * as utils from './utils';
import {
  checkValid,
  Conversion,
  type CopyOptions,
  fromDefault,
  fromJSON,
  recordJSON,
  toDefault,
  toJSON,
  Wrapping,
} from './values';

export {LogicalType, LongType, RealType};

// Convenience imports.
const {isBufferLike} = utils;

const j = utils.printJSON;

// Random generator.
const RANDOM = new utils.Lcg();

// Encoding tap (shared for performance).
const TAP = Tap.withCapacity(1024);

// Preserve a leading BOM as data when promoting bytes to a string.
const STRICT_UTF8 = new TextDecoder('utf-8', {fatal: true, ignoreBOM: true});

type CheckHook = (value: unknown, type: RealType) => void;

/**
 * "Abstract" base Avro type.
 *
 * This class' constructor will register any named types to support recursive
 * schemas. All type values are represented in memory similarly to their JSON
 * representation, except for:
 *
 * + `bytes` and `fixed` which are represented as `Uint8Array`s.
 * + `union`s which will be "unwrapped" unless the `wrapUnions` option is set.
 *
 *  See individual subclasses for details.
 */
class RealType implements Type {
  readonly _hash: Hash;
  declare _branchConstructor: any;
  declare readonly name: string | undefined;
  declare readonly aliases: string[] | undefined;
  declare readonly doc: string | undefined;

  get typeName(): string {
    throw new Error('missing type name');
  }

  constructor(schema?: any, opts?: any) {
    const type = opts?.[logical] ?? this;
    if (type !== this) {
      type._underlyingType = this;
      delete opts[logical];
    }
    // Lazily instantiated hash string. It will be generated the first time the
    // type's default fingerprint is computed (for example when using `equals`).
    // We use a mutable object since types are frozen after instantiation.
    this._hash = new Hash();
    this.name = undefined;
    this.aliases = undefined;
    this.doc = schema && schema.doc ? '' + schema.doc : undefined;

    if (schema) {
      // This is a complex (i.e. non-primitive) type.
      let name = schema.name;
      const namespace =
        schema.namespace === undefined
          ? opts && opts.namespace
          : schema.namespace;
      if (name !== undefined) {
        // This isn't an anonymous type.
        name = maybeQualify(name, namespace);
        if (isPrimitive(name)) {
          // Avro doesn't allow redefining primitive names.
          throw new Error(`cannot rename primitive type: ${j(name)}`);
        }
        const registry = opts && opts.registry;
        if (registry) {
          if (registry[name] !== undefined) {
            throw new Error(`duplicate type name: ${name}`);
          }
          registry[name] = type;
        }
      } else if (opts && opts.noAnonymousTypes) {
        throw new Error(`missing name property in schema: ${j(schema)}`);
      }
      this.name = name;
      this.aliases = schema.aliases
        ? schema.aliases.map((s: any) => {
            return maybeQualify(s, namespace);
          })
        : [];
    }
  }

  static forSchema(schema: any, options?: ParseTypeOptions): Type {
    const opts = context(options);

    let UnionType = (function (wrapUnions: unknown) {
      if (wrapUnions === true) {
        wrapUnions = 'always';
      } else if (wrapUnions === false) {
        wrapUnions = 'never';
      } else if (wrapUnions === undefined) {
        wrapUnions = 'auto';
      } else if (typeof wrapUnions == 'string') {
        wrapUnions = wrapUnions.toLowerCase();
      } else if (typeof wrapUnions === 'function') {
        wrapUnions = 'auto';
      }
      switch (wrapUnions) {
        case 'always':
          return WrappedUnionType;
        case 'never':
          return UnwrappedUnionType;
        case 'auto':
          return undefined; // Determined dynamically later on.
        default:
          throw new Error(`invalid wrap unions option: ${j(wrapUnions)}`);
      }
    })(opts.wrapUnions);

    if (schema === null) {
      // Let's be helpful for this common error.
      throw new Error('invalid type: null (did you mean "null"?)');
    }

    if (RealType.isType(schema)) {
      return schema;
    }

    let type;
    if (
      opts.typeHook &&
      (type = opts.typeHook(schema, opts, {
        namespace: opts.namespace,
        path: opts.path,
      }))
    ) {
      if (!RealType.isType(type)) {
        throw new Error(`invalid typehook return value: ${j(type)}`);
      }
      return type;
    }

    if (typeof schema == 'string') {
      // Type reference.
      schema = maybeQualify(schema, opts.namespace);
      type = opts.registry[schema];
      if (type) {
        // Type was already defined, return it.
        return type;
      }
      if (isPrimitive(schema)) {
        // Reference to a primitive type. These are also defined names by
        // default so we create the appropriate type and it to the registry for
        // future reference.
        type = RealType.forSchema({type: schema}, opts);
        opts.registry[schema] = type;
        return type;
      }
      throw new Error(`undefined type name: ${schema}`);
    }

    if (schema.logicalType && opts.logicalTypes && !opts[logical]) {
      const DerivedType = opts.logicalTypes[schema.logicalType];
      // TODO: check to ensure DerivedType was derived from LogicalType via ES6
      // subclassing; otherwise it will not work properly
      if (DerivedType) {
        const registry: Record<string, any> = {};
        Object.keys(opts.registry).forEach((key) => {
          registry[key] = opts.registry[key];
        });
        try {
          return new DerivedType(schema, opts);
        } catch (err) {
          if (opts.assertLogicalTypes) {
            // The spec mandates that we fall through to the underlying type if
            // the logical type is invalid. We provide this option to ease
            // debugging.
            throw err;
          }

          for (const key of Object.keys(opts.registry)) {
            if (!Object.prototype.hasOwnProperty.call(registry, key)) {
              delete opts.registry[key];
            }
          }
          Object.assign(opts.registry, registry);
        }
      }
    }

    if (Array.isArray(schema)) {
      // Union.
      // We temporarily clear the logical type since we instantiate the branch's
      // types before the underlying union's type (necessary to decide whether
      // the union is ambiguous or not).
      const branchOptions = {...opts, [logical]: undefined};
      const types = schema.map((obj, i) => {
        return RealType.forSchema(obj, child(branchOptions, String(i)));
      });
      let projectionFn;
      if (!UnionType) {
        if (typeof opts.wrapUnions === 'function') {
          // we have a projection function
          projectionFn = opts.wrapUnions(types);
          UnionType =
            typeof projectionFn !== 'undefined'
              ? UnwrappedUnionType
              : WrappedUnionType;
        } else {
          UnionType = isAmbiguous(types)
            ? WrappedUnionType
            : UnwrappedUnionType;
        }
      }

      type = new UnionType(types, opts, projectionFn);
    } else {
      // New type definition.
      type = (function (typeName): any {
        const Constructor = TYPES[typeName];
        if (Constructor === undefined) {
          throw new Error(`unknown type: ${j(typeName)}`);
        }
        return new Constructor(schema, opts);
      })(schema.type);
    }
    return type;
  }

  static forValue(val: any, opts?: any): any {
    opts = Object.assign({}, opts);

    // Sentinel used when inferring the types of empty arrays.
    opts.emptyArrayType =
      opts.emptyArrayType ||
      RealType.forSchema({
        type: 'array',
        items: 'null',
      });

    // Optional custom inference hook.
    if (opts.valueHook) {
      const type = opts.valueHook(val, opts);
      if (type !== undefined) {
        if (!RealType.isType(type)) {
          throw new Error(`invalid value hook return value: ${j(type)}`);
        }
        return type;
      }
    }

    // Default inference logic.
    switch (typeof val) {
      case 'string':
        return RealType.forSchema('string', opts);
      case 'boolean':
        return RealType.forSchema('boolean', opts);
      case 'number':
        if ((val | 0) === val) {
          return RealType.forSchema('int', opts);
        } else if (Math.abs(val) < 9007199254740991) {
          return RealType.forSchema('float', opts);
        }
        return RealType.forSchema('double', opts);
      case 'object': {
        if (val === null) {
          return RealType.forSchema('null', opts);
        } else if (Array.isArray(val)) {
          if (!val.length) {
            return opts.emptyArrayType;
          }
          return RealType.forSchema(
            {
              type: 'array',
              items: RealType.forTypes(
                val.map((v) => {
                  return RealType.forValue(v, opts);
                }),
                opts
              ),
            },
            opts
          );
        } else if (isBufferLike(val)) {
          return RealType.forSchema('bytes', opts);
        }
        const fieldNames = Object.keys(val);
        if (
          fieldNames.some((s) => {
            return !utils.isValidName(s);
          })
        ) {
          // We have to fall back to a map.
          return RealType.forSchema(
            {
              type: 'map',
              values: RealType.forTypes(
                fieldNames!.map((s) => {
                  return RealType.forValue(val[s], opts);
                }),
                opts
              ),
            },
            opts
          );
        }
        return RealType.forSchema(
          {
            type: 'record',
            fields: fieldNames!.map((s) => {
              return {name: s, type: RealType.forValue(val[s], opts)};
            }),
          },
          opts
        );
      }
      default:
        throw new Error(`cannot infer type from: ${j(val)}`);
    }
  }

  static forTypes(types: any, opts?: any): any {
    if (!types.length) {
      throw new Error('no types to combine');
    }
    if (types.length === 1) {
      return types[0]; // Nothing to do.
    }
    opts = Object.assign({}, opts);

    // Extract any union types, with special care for wrapped unions (see
    // below).
    let expanded: any = [];
    let numWrappedUnions = 0;
    let isValidWrappedUnion = true;
    types.forEach((type: any) => {
      switch (type.typeName) {
        case 'union:unwrapped':
          isValidWrappedUnion = false;
          expanded = expanded.concat(type.types);
          break;
        case 'union:wrapped':
          numWrappedUnions++;
          expanded = expanded.concat(type.types);
          break;
        case 'null':
          expanded.push(type);
          break;
        default:
          isValidWrappedUnion = false;
          expanded.push(type);
      }
    });
    if (numWrappedUnions) {
      if (!isValidWrappedUnion) {
        // It is only valid to combine wrapped unions when no other type is
        // present other than wrapped unions and nulls (otherwise the values of
        // others wouldn't be valid in the resulting union).
        throw new Error('cannot combine wrapped union');
      }
      const branchTypes: Record<string, any> = {};
      expanded.forEach((type: any) => {
        const name = type.branchName;
        const branchType = branchTypes[name];
        if (!branchType) {
          branchTypes[name] = type;
        } else if (!type.equals(branchType)) {
          throw new Error('inconsistent branch type');
        }
      });
      const wrapUnions = opts.wrapUnions;
      let unionType;
      opts.wrapUnions = true;
      try {
        unionType = RealType.forSchema(
          Object.keys(branchTypes).map((name) => {
            return branchTypes[name];
          }),
          opts
        );
      } finally {
        opts.wrapUnions = wrapUnions;
      }
      return unionType;
    }

    // Group types by category, similar to the logic for unwrapped unions.
    const bucketized: Record<string, any> = {};
    expanded.forEach((type: any) => {
      const bucket = getTypeBucket(type);
      let bucketTypes = bucketized[bucket];
      if (!bucketTypes) {
        bucketized[bucket] = bucketTypes = [];
      }
      bucketTypes.push(type);
    });

    // Generate the "augmented" type for each group.
    const buckets = Object.keys(bucketized);
    const augmented: any = buckets.map((bucket) => {
      let bucketTypes = bucketized[bucket];
      if (bucketTypes.length === 1) {
        return bucketTypes[0];
      }
      switch (bucket) {
        case 'null':
        case 'boolean':
          return bucketTypes[0];
        case 'number':
          return combineNumbers(bucketTypes);
        case 'string':
          return combineStrings(bucketTypes, opts);
        case 'buffer':
          return combineBuffers(bucketTypes, opts);
        case 'array':
          // Remove any sentinel arrays (used when inferring from empty
          // arrays) to avoid making things nullable when they shouldn't be.
          bucketTypes = bucketTypes.filter((t: any) => {
            return t !== opts.emptyArrayType;
          });
          if (!bucketTypes.length) {
            // We still don't have a real type, just return the sentinel.
            return opts.emptyArrayType;
          }
          return RealType.forSchema(
            {
              type: 'array',
              items: RealType.forTypes(
                bucketTypes.map((t: any) => {
                  return t.itemsType;
                }),
                opts
              ),
            },
            opts
          );
        default:
          return combineObjects(bucketTypes, opts);
      }
    });

    if (augmented.length === 1) {
      return augmented[0];
    }
    // We return an (unwrapped) union of all augmented types.
    return RealType.forSchema(augmented, opts);
  }

  static isType(...args: unknown[]): boolean {
    const l = args.length;
    if (!l) {
      return false;
    }

    const any = args[0] as Partial<RealType> | null;
    if (
      !any ||
      typeof any._update != 'function' ||
      typeof any.fingerprint != 'function'
    ) {
      // Not fool-proof, but most likely good enough.
      return false;
    }

    if (l === 1) {
      // No type names specified, we are done.
      return true;
    }

    // We check if at least one of the prefixes matches.
    const typeName = any.typeName!;
    for (let i = 1; i < l; i++) {
      if (typeName.indexOf(args[i] as string) === 0) {
        return true;
      }
    }
    return false;
  }

  static __setMaxCollectionItems(n: number): void {
    Tap.__setMaxCollectionItems(n);
  }

  static __reset(size: number): void {
    TAP.reinitialize(size);
  }

  get branchName(): any {
    const type = RealType.isType(this, 'logical')
      ? (this as any).underlyingType
      : this;
    if (type.name) {
      return type.name;
    }
    if (RealType.isType(type, 'abstract')) {
      return type._concreteTypeName;
    }
    return RealType.isType(type, 'union') ? undefined : type.typeName;
  }

  clone(val: any, opts?: any): any {
    if (opts) {
      opts = {
        coerce: Number(!!opts.coerceBuffers), // Coerce JSON to Buffer.
        fieldHook: opts.fieldHook,
        qualifyNames: !!opts.qualifyNames,
        skip: !!opts.skipMissingFields,
        wrap: Number(!!opts.wrapUnions), // Wrap first match into union.
      };
      return this._copy(val, opts);
    }
    // If no modifications are required, we can get by with a serialization
    // roundtrip (generally much faster than a standard deep copy).
    return this.binaryDecode(this.binaryEncode(val));
  }

  binaryCompare(buf1: Uint8Array, buf2: Uint8Array): any {
    return this._match(Tap.fromBuffer(buf1), Tap.fromBuffer(buf2));
  }

  createResolver(type: any, opts?: any): any {
    if (!RealType.isType(type)) {
      // More explicit error message than the "incompatible type" thrown
      // otherwise (especially because of the overridden `toJSON` method).
      throw new Error(`not a type: ${j(type)}`);
    }

    if (
      !RealType.isType(this, 'union', 'logical') &&
      RealType.isType(type, 'logical')
    ) {
      // Trying to read a logical type as a built-in: unwrap the logical type.
      // Note that we exclude unions to support resolving into unions containing
      // logical types.
      return this.createResolver(type.underlyingType, opts);
    }

    opts = Object.assign({}, opts);
    opts.registry = opts.registry || {};

    let resolver, key;
    if (
      RealType.isType(this, 'record', 'error') &&
      RealType.isType(type, 'record', 'error')
    ) {
      // We allow conversions between records and errors.
      key = this.name + ':' + type.name; // ':' is illegal in Avro type names.
      resolver = opts.registry[key];
      if (resolver) {
        return resolver;
      }
    }

    resolver = new Resolver(this, type);
    if (key) {
      // Register resolver early for recursive schemas.
      opts.registry[key] = resolver;
    }

    if (RealType.isType(type, 'union')) {
      const resolvers = type.types.map(function (this: any, t: any): any {
        return this.createResolver(t, opts);
      }, this);
      resolver._read = function (tap: Tap): any {
        const index = tap.readLong();
        const resolver = resolvers[index];
        if (resolver === undefined) {
          throw new Error(`invalid union index: ${index}`);
        }
        return resolvers[index]._read(tap);
      };
    } else {
      this._update(resolver, type, opts);
    }

    if (!resolver._read) {
      throw new Error(`cannot read ${type} as ${this}`);
    }
    return Object.freeze(resolver);
  }

  binarySkipAt(buf: Uint8Array, pos?: number): number {
    const tap = Tap.fromBuffer(buf, pos);
    this._skip(tap);
    return tap.isValid() ? tap.pos : -1;
  }

  binaryDecodeAt(
    buf: Uint8Array,
    pos?: number,
    resolver?: any
  ): {value: any; offset: number} {
    const tap = Tap.fromBuffer(buf, pos);
    const val = readValue(this, tap, resolver);
    if (!tap.isValid()) {
      return {value: undefined, offset: -1};
    }
    return {value: val, offset: tap.pos};
  }

  binaryEncodeAt(val: unknown, buf: Uint8Array, pos?: number): number {
    const tap = Tap.fromBuffer(buf, pos);
    this._write(tap, val);
    if (!tap.isValid()) {
      // Don't throw as there is no way to predict this. We also return the
      // number of missing bytes to ease resizing.
      return buf.length - tap.pos;
    }
    return tap.pos;
  }

  equals(type: any, opts?: any): boolean {
    const canon = // Canonical equality.
      RealType.isType(type) && this._getCachedHash() === type._getCachedHash();
    if (!canon || !(opts && opts.strict)) {
      return canon;
    }
    return (
      JSON.stringify(this.schema({exportAttrs: true})) ===
      JSON.stringify(type.schema({exportAttrs: true}))
    );
  }

  /**
   * Get this type's schema fingerprint (lazily calculated and cached).
   * Differs from {@link fingerprint} in that it returns the string
   * representation of the fingerprint as it's stored internally.
   * @returns {string}
   */
  _getCachedHash(): string {
    if (!this._hash.hash) {
      const schemaStr = JSON.stringify(this.schema());
      // Cache the hash as a binary string to avoid overhead and also return a
      // fresh copy every time
      // https://stackoverflow.com/questions/45803829/memory-overhead-of-typed-arrays-vs-strings/45808835#45808835
      this._hash.hash = utils.bufferToBinaryString(utils.getHash(schemaStr));
    }
    return this._hash.hash;
  }

  fingerprint(algorithm?: string): Uint8Array<ArrayBufferLike> {
    if (!algorithm) {
      return utils.binaryStringToBuffer(this._getCachedHash());
    }
    return utils.getHash(JSON.stringify(this.schema()), algorithm);
  }

  binaryDecode(buf: Uint8Array, resolver?: Resolver, noCheck?: boolean): any {
    const tap = Tap.fromBuffer(buf, 0);
    const val = readValue(this, tap, resolver, noCheck);
    if (!tap.isValid()) {
      throw new Error('truncated buffer');
    }
    if (!noCheck && tap.pos < buf.length) {
      throw new Error('trailing data');
    }
    return val;
  }

  checkValid(value: unknown, opts?: ValidationOptions): void {
    checkValid(this, value, opts);
  }
  jsonDecode(data: unknown, resolver?: Resolver): any {
    if (resolver) {
      const writer = resolver._writerType;
      return this.binaryDecode(
        writer.binaryEncode(writer.jsonDecode(data)),
        resolver
      );
    }
    return fromJSON(this, data);
  }
  jsonEncode(value: unknown, opts?: JsonEncodeOptions): unknown {
    return toJSON(this, value, opts);
  }

  inspect(): string {
    const typeName = this.typeName;
    const className = getClassName(typeName);
    if (isPrimitive(typeName)) {
      // The class name is sufficient to identify the type.
      return `<${className}>`;
    }
    // We add a little metadata for convenience.
    const obj = this.schema({exportAttrs: true, noDeref: true});
    if (typeof obj == 'object' && !RealType.isType(this, 'logical')) {
      Reflect.deleteProperty(obj, 'type'); // Would be redundant with constructor name.
    }
    return `<${className} ${j(obj)}>`;
  }

  isValid(val: unknown, opts?: ValidationOptions): val is unknown {
    // We only have a single flag for now, so no need to complicate things.
    const flags = Number(!!opts?.noUndeclaredFields);
    const errorHook = opts && opts.errorHook;
    let hook, path: string[] | undefined;
    if (errorHook) {
      path = [];
      hook = function (this: unknown, any: unknown, type: RealType): void {
        errorHook.call(this, path!.slice(), any, type, val);
      };
    }
    return this._check(val, flags, hook, path);
  }

  schema(opts?: SchemaOptions): Schema {
    // Copy the options to avoid mutating the original options object when we
    // add the registry of dereferenced types.
    return this._attrs(
      {},
      {
        exportAttrs: !!(opts && opts.exportAttrs),
        noDeref: !!(opts && opts.noDeref),
      }
    );
  }

  binaryEncode(val: unknown): Uint8Array<ArrayBufferLike> {
    TAP.pos = 0;
    this._write(TAP, val);
    if (TAP.isValid()) {
      return TAP.toBuffer();
    }
    const buf = new Uint8Array(TAP.pos);
    this._write(Tap.fromBuffer(buf), val);
    return buf;
  }

  toJSON(): Schema {
    // Convenience to allow using `JSON.stringify(type)` to get a type's schema.
    return this.schema({exportAttrs: true});
  }

  toString(): string {
    return JSON.stringify(this.schema({noDeref: true}));
  }

  wrap(val: any): any {
    const Branch = this._branchConstructor;
    return Branch === null ? null : new Branch(val);
  }

  _attrs(derefed: any, opts?: any): any {
    // This function handles a lot of the common logic to schema generation
    // across types, for example keeping track of which types have already been
    // de-referenced (i.e. derefed).
    const name = this.name;
    if (name !== undefined) {
      if (opts.noDeref || derefed[name]) {
        return name;
      }
      derefed[name] = true;
    }
    let schema: Record<string, any> = {};
    // The order in which we add fields to the `schema` object matters here.
    // Since JS objects are unordered, this implementation (unfortunately)
    // relies on engines returning properties in the same order that they are
    // inserted in. This is not in the JS spec, but can be "somewhat" safely
    // assumed (see http://stackoverflow.com/q/5525795/1062617).
    if (this.name !== undefined) {
      schema.name = name;
    }
    schema.type = this.typeName;
    const derefedSchema = this._deref(schema, derefed, opts);
    if (derefedSchema !== undefined) {
      // We allow the original schema to be overridden (this will happen for
      // primitive types and logical types).
      schema = derefedSchema;
    }
    if (opts.exportAttrs) {
      if (this.aliases && this.aliases.length) {
        schema.aliases = this.aliases;
      }
      if (this.doc !== undefined) {
        schema.doc = this.doc;
      }
    }
    return schema;
  }

  _createBranchConstructor(): any {
    const name = this.branchName;
    if (name === 'null') {
      return null;
    }
    const attr = ~name.indexOf('.') ? "this['" + name + "']" : 'this.' + name;
    const body = 'return function Branch$(val) { ' + attr + ' = val; };';

    const Branch = new Function(body)();
    Branch.type = this;

    Branch.prototype.unwrap = new Function('return ' + attr + ';');
    return Branch;
  }

  _peek(tap: Tap): any {
    const pos = tap.pos;
    const val = this._read(tap);
    tap.pos = pos;
    return val;
  }

  compare(..._args: any[]): any {
    utils.abstractFunction();
  }
  random(..._args: any[]): any {
    utils.abstractFunction();
  }
  _check(
    _value: unknown,
    _flags?: number,
    _hook?: CheckHook,
    _path?: string[]
  ): boolean {
    utils.abstractFunction();
  }
  _copy(..._args: any[]): any {
    utils.abstractFunction();
  }
  _deref(..._args: any[]): any {
    utils.abstractFunction();
  }
  _match(_a: Tap, _b: Tap): number {
    utils.abstractFunction();
  }
  _read(_tap: Tap): any {
    utils.abstractFunction();
  }
  _skip(_tap: Tap): void {
    utils.abstractFunction();
  }
  _update(..._args: any[]): any {
    utils.abstractFunction();
  }
  _write(_tap: Tap, _value: unknown): void {
    utils.abstractFunction();
  }
}

// Implementations.

/**
 * Base primitive Avro type.
 *
 * Most of the primitive types share the same cloning and resolution
 * mechanisms, provided by this class. This class also lets us conveniently
 * check whether a type is a primitive using `instanceof`.
 */
class PrimitiveType extends RealType {
  constructor(noFreeze?: boolean) {
    super();
    this._branchConstructor = this._createBranchConstructor();
    if (!noFreeze) {
      // Abstract long types can't be frozen at this stage.
      Object.freeze(this);
    }
  }

  override _update(resolver: any, type: any): void {
    if (type.typeName === this.typeName) {
      resolver._read = this._read;
    }
  }

  override _copy(val: any): any {
    this._check(val, undefined, throwInvalidError);
    return val;
  }

  override _deref(): string {
    return this.typeName;
  }

  override compare(a: any, b: any): number {
    return utils.compare(a, b);
  }
}

/** Nulls. */
class NullType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = val === null;
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(): null {
    return null;
  }

  override _skip(): void {}

  override _write(_tap: Tap, val: any): void {
    if (val !== null) {
      throwInvalidError(val, this);
    }
  }

  override _match(): number {
    return 0;
  }
}

NullType.prototype.compare = NullType.prototype._match;

Object.defineProperty(NullType.prototype, 'typeName', {value: 'null'});

NullType.prototype.random = NullType.prototype._read;

/** Booleans. */
class BooleanType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = typeof val == 'boolean';
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): boolean {
    return tap.readBoolean();
  }

  override _skip(tap: Tap): void {
    tap.skipBoolean();
  }

  override _write(tap: Tap, val: any): void {
    if (typeof val != 'boolean') {
      throwInvalidError(val, this);
    }
    tap.writeBoolean(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchBoolean(tap2);
  }

  override random(): boolean {
    return RANDOM.nextBoolean();
  }
}

Object.defineProperty(BooleanType.prototype, 'typeName', {value: 'boolean'});

/** Integers. */
class IntType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = val === (val | 0);
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): number {
    return tap.readInt();
  }

  override _skip(tap: Tap): void {
    tap.skipInt();
  }

  override _write(tap: Tap, val: any): void {
    if (val !== (val | 0)) {
      throwInvalidError(val, this);
    }
    tap.writeLong(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchInt(tap2);
  }

  override random(): number {
    return RANDOM.nextInt(1000) | 0;
  }
}

Object.defineProperty(IntType.prototype, 'typeName', {value: 'int'});

/**
 * Longs.
 *
 * We can't capture all the range unfortunately since JavaScript represents all
 * numbers internally as `double`s, so the default implementation plays safe
 * and throws rather than potentially silently change the data. See `__with` or
 * `AbstractLongType` below for a way to implement a custom long type.
 */
class LongType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = typeof val == 'number' && val % 1 === 0 && isSafeLong(val);
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): number {
    const n = tap.readLong();
    if (!isSafeLong(n)) {
      throw new Error('potential precision loss');
    }
    return n;
  }

  override _skip(tap: Tap): void {
    tap.skipLong();
  }

  override _write(tap: Tap, val: any): void {
    if (typeof val != 'number' || val % 1 || !isSafeLong(val)) {
      throwInvalidError(val, this);
    }
    tap.writeLong(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchLong(tap2);
  }

  override _update(resolver: any, type: any): void {
    switch (type.typeName) {
      case 'int':
        resolver._read = type._read;
        break;
      case 'abstract:long':
      case 'long':
        resolver._read = this._read; // In case `type` is an `AbstractLongType`.
    }
  }

  override random(): number {
    return RANDOM.nextInt();
  }

  static __with(methods: any, noUnpack?: boolean): Readonly<AbstractLongType> {
    methods = methods || {}; // Will give a more helpful error message.
    // We map some of the methods to a different name to be able to intercept
    // their input and output (otherwise we wouldn't be able to perform any
    // unpacking logic, and the type wouldn't work when nested).
    const mapping = {
      toBuffer: '_toBuffer',
      fromBuffer: '_fromBuffer',
      fromJSON: '_fromJSON',
      toJSON: '_toJSON',
      isValid: '_isValid',
      compare: 'compare',
    };
    const type = new AbstractLongType(noUnpack);
    Object.keys(mapping).forEach((name) => {
      if (methods[name] === undefined) {
        throw new Error(`missing method implementation: ${name}`);
      }
      (type as any)[mapping[name as keyof typeof mapping]] = methods[name];
    });
    return Object.freeze(type);
  }
}

Object.defineProperty(LongType.prototype, 'typeName', {value: 'long'});

/** Floats. */
class FloatType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = typeof val == 'number';
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): number {
    return tap.readFloat();
  }

  override _skip(tap: Tap): void {
    tap.skipFloat();
  }

  override _write(tap: Tap, val: any): void {
    if (typeof val != 'number') {
      throwInvalidError(val, this);
    }
    tap.writeFloat(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchFloat(tap2);
  }

  override _update(resolver: any, type: any): void {
    switch (type.typeName) {
      case 'float':
      case 'int':
        resolver._read = type._read;
        break;
      case 'abstract:long':
      case 'long':
        // No need to worry about precision loss here since we're always
        // rounding to float anyway.
        resolver._read = function (tap: Tap): number {
          return tap.readLong();
        };
    }
  }

  override random(): number {
    return RANDOM.nextFloat(1e3);
  }
}

Object.defineProperty(FloatType.prototype, 'typeName', {value: 'float'});

/** Doubles. */
class DoubleType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = typeof val == 'number';
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): number {
    return tap.readDouble();
  }

  override _skip(tap: Tap): void {
    tap.skipDouble();
  }

  override _write(tap: Tap, val: any): void {
    if (typeof val != 'number') {
      throwInvalidError(val, this);
    }
    tap.writeDouble(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchDouble(tap2);
  }

  override _update(resolver: any, type: any): void {
    switch (type.typeName) {
      case 'double':
      case 'float':
      case 'int':
        resolver._read = type._read;
        break;
      case 'abstract:long':
      case 'long':
        // Similar to inside `FloatType`, no need to worry about precision loss
        // here since we're always rounding to double anyway.
        resolver._read = function (tap: Tap): number {
          return tap.readLong();
        };
    }
  }

  override random(): number {
    return RANDOM.nextFloat();
  }
}

Object.defineProperty(DoubleType.prototype, 'typeName', {value: 'double'});

/** Strings. */
class StringType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = typeof val == 'string';
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): string | undefined {
    return tap.readString();
  }

  override _skip(tap: Tap): void {
    tap.skipString();
  }

  override _write(tap: Tap, val: any): void {
    if (typeof val != 'string') {
      throwInvalidError(val, this);
    }
    tap.writeString(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchBytes(tap2);
  }

  override compare(val1: string, val2: string): number {
    if (val1 === val2) {
      return 0;
    }
    const n = Math.min(val1.length, val2.length);
    for (let i = 0; i < n; i++) {
      const c1 = val1.charCodeAt(i);
      const c2 = val2.charCodeAt(i);
      if (c1 !== c2) {
        if (c1 >= 0xd800 && c2 >= 0xd800) {
          // Flip bit 13 to sort surrogates after U+E000 through U+FFFF
          // while preserving the order within each range.
          return (c1 ^ 0x2000) < (c2 ^ 0x2000) ? -1 : 1;
        }
        return c1 < c2 ? -1 : 1;
      }
    }
    return val1.length < val2.length ? -1 : 1;
  }

  override _update(resolver: any, type: any): void {
    switch (type.typeName) {
      case 'bytes':
        resolver._read = (tap: Tap) => {
          const bytes = tap.readBytes();
          return bytes && STRICT_UTF8.decode(bytes);
        };
        break;
      case 'string':
        resolver._read = this._read;
    }
  }

  override random(): string {
    return RANDOM.nextString(RANDOM.nextInt(32));
  }
}

Object.defineProperty(StringType.prototype, 'typeName', {value: 'string'});

/**
 * Bytes.
 *
 * These are represented in memory as `Uint8Array`s rather than binary-encoded
 * strings. This is more efficient (when decoding/encoding from bytes, the
 * common use-case), idiomatic, and convenient.
 *
 * Note the coercion in `_copy`.
 */
class BytesType extends PrimitiveType {
  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = isBufferLike(val);
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): Uint8Array<ArrayBufferLike> | undefined {
    return tap.readBytes();
  }

  override _skip(tap: Tap): void {
    tap.skipBytes();
  }

  override _write(tap: Tap, val: any): void {
    if (!isBufferLike(val)) {
      throwInvalidError(val, this);
    }
    tap.writeBytes(val);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchBytes(tap2);
  }

  override _update(resolver: any, type: any): void {
    switch (type.typeName) {
      case 'bytes':
      case 'string':
        resolver._read = this._read;
    }
  }

  override _copy(obj: any, opts?: CopyOptions): string | Uint8Array<any> {
    let buf;
    switch (opts?.coerce) {
      case Conversion.ToJSON: // Coerce buffers to strings.
        this._check(obj, undefined, throwInvalidError);
        return utils.bufferToBinaryString(obj);
      case Conversion.FromJSON: // Coerce strings to buffers.
        if (typeof obj != 'string') {
          throw new Error(`cannot coerce to buffer: ${j(obj)}`);
        }
        buf = utils.binaryStringToBuffer(obj);
        this._check(buf, undefined, throwInvalidError);
        return buf;
      case Conversion.Buffer: // Coerce buffer JSON representation to buffers.
        if (!isJsonBuffer(obj)) {
          throw new Error(`cannot coerce to buffer: ${j(obj)}`);
        }
        buf = new Uint8Array(obj.data);
        this._check(buf, undefined, throwInvalidError);
        return buf;
      default: // Copy buffer.
        this._check(obj, undefined, throwInvalidError);
        return new Uint8Array(obj);
    }
  }

  override random(): Uint8Array<ArrayBuffer> {
    return RANDOM.nextBuffer(RANDOM.nextInt(32));
  }
}

BytesType.prototype.compare = utils.bufCompare;

Object.defineProperty(BytesType.prototype, 'typeName', {value: 'bytes'});

/** Base "abstract" Avro union type. */
class UnionType extends RealType {
  declare types: any;
  declare _branchIndices: any;

  constructor(schema?: any, opts?: any) {
    super(undefined, opts);

    if (!Array.isArray(schema)) {
      throw new Error(`non-array union schema: ${j(schema)}`);
    }
    if (!schema.length) {
      throw new Error('empty union');
    }
    this.types = Object.freeze(
      schema.map((obj, i) => {
        return RealType.forSchema(obj, child(opts, String(i)));
      })
    );

    this._branchIndices = {};
    this.types.forEach(function (this: any, type: any, i: any): void {
      if (RealType.isType(type, 'union')) {
        throw new Error('unions cannot be directly nested');
      }
      const branch = type.branchName;
      if (this._branchIndices[branch] !== undefined) {
        throw new Error(`duplicate union branch name: ${j(branch)}`);
      }
      this._branchIndices[branch] = i;
    }, this);
  }

  override _skip(tap: Tap): void {
    this.types[tap.readLong()]._skip(tap);
  }

  override _match(tap1: Tap, tap2: Tap): any {
    const n1 = tap1.readLong();
    const n2 = tap2.readLong();
    if (n1 === n2) {
      return this.types[n1]._match(tap1, tap2);
    }
    return n1 < n2 ? -1 : 1;
  }

  override _deref(_schema: any, derefed: any, opts?: any): any {
    return this.types.map((t: any) => {
      return t._attrs(derefed, opts);
    });
  }
}

// Cannot be defined as a class method because it's used as a constructor.
// https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Functions/Method_definitions#method_definitions_are_not_constructable
UnionType.prototype._branchConstructor = function (): never {
  throw new Error('unions cannot be directly wrapped');
};

function generateProjectionIndexer(projectionFn?: any): (val: any) => number {
  return (val: any) => {
    const index = projectionFn(val);
    if (typeof index !== 'number') {
      throw new Error(`Projected index '${index}' is not valid`);
    }
    return index;
  };
}

function generateDefaultIndexer(types: any, self: any): (val: any) => any {
  const dynamicBranches: any = [];
  const bucketIndices: Record<string, any> = {};

  const getBranchIndex = (
    any: unknown,
    index: number | undefined
  ): number | undefined => {
    const logicalBranches = dynamicBranches;
    for (let i = 0, l = logicalBranches.length; i < l; i++) {
      const branch = logicalBranches[i];
      if (branch.type._check(any)) {
        if (index === undefined) {
          index = branch.index;
        } else {
          // More than one branch matches the value so we aren't guaranteed to
          // infer the correct type. We throw rather than corrupt data. This can
          // be fixed by "tightening" the logical types.
          throw new Error('ambiguous conversion');
        }
      }
    }
    return index;
  };

  types.forEach(function (type: any, index: any): void {
    if (RealType.isType(type, 'abstract', 'logical')) {
      dynamicBranches.push({index, type});
    } else {
      const bucket = getTypeBucket(type);
      if (bucketIndices[bucket] !== undefined) {
        throw new Error(`ambiguous unwrapped union: ${j(self)}`);
      }
      bucketIndices[bucket] = index;
    }
  });
  return (val: any) => {
    let index = bucketIndices[getValueBucket(val)];
    if (dynamicBranches.length) {
      // Slower path, we must run the value through all branches.
      index = getBranchIndex(val, index);
    }
    return index;
  };
}

/**
 * "Natural" union type.
 *
 * This representation doesn't require a wrapping object and is therefore
 * simpler and generally closer to what users expect. However it cannot be used
 * to represent all Avro unions since some lead to ambiguities (e.g. if two
 * number types are in the union).
 *
 * Currently, this union supports at most one type in each of the categories
 * below:
 *
 * + `null`
 * + `boolean`
 * + `int`, `long`, `float`, `double`
 * + `string`, `enum`
 * + `bytes`, `fixed`
 * + `array`
 * + `map`, `record`
 */
class UnwrappedUnionType extends UnionType {
  declare types: any;
  declare _getIndex: any;
  declare _branchIndices: any;

  constructor(
    schema: any,
    opts: any,
    /* @private parameter */ _projectionFn: any
  ) {
    super(schema, opts);

    if (!_projectionFn && opts && typeof opts.wrapUnions === 'function') {
      _projectionFn = opts.wrapUnions(this.types);
    }
    this._getIndex = _projectionFn
      ? generateProjectionIndexer(_projectionFn)
      : generateDefaultIndexer(this.types, this);

    Object.freeze(this);
  }

  override _check(
    val: any,
    flags?: number,
    hook?: CheckHook,
    path?: string[]
  ): any {
    const index = this._getIndex(val);
    const b = index !== undefined;
    if (b) {
      return this.types[index]._check(val, flags, hook, path);
    }
    if (hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): any {
    const index = tap.readLong();
    const branchType = this.types[index];
    if (branchType) {
      return branchType._read(tap);
    }
    throw new Error(`invalid union index: ${index}`);
  }

  override _write(tap: Tap, val: any): void {
    const index = this._getIndex(val);
    if (index === undefined) {
      throwInvalidError(val, this);
    }
    tap.writeLong(index);
    if (val !== null) {
      this.types[index]._write(tap, val);
    }
  }

  override _update(resolver: any, type: any, opts?: any): void {
    for (let i = 0, l = this.types.length; i < l; i++) {
      let typeResolver;
      try {
        typeResolver = this.types[i].createResolver(type, opts);
      } catch {
        continue;
      }
      resolver._read = function (tap: Tap): any {
        return typeResolver._read(tap);
      };
      return;
    }
  }

  override _copy(val: any, opts?: CopyOptions): any {
    const coerce = opts?.coerce;
    const wrap = opts?.wrap;
    let index;
    if (wrap === Wrapping.ReadDefault) {
      // We are parsing a default, so always use the first branch's type.
      index = 0;
    } else {
      switch (coerce) {
        case Conversion.Buffer:
          // Using the `coerceBuffers` option can cause corruption and erroneous
          // failures with unwrapped unions (in rare cases when the union also
          // contains a record which matches a buffer's JSON representation).
          if (isJsonBuffer(val)) {
            const bufIndex = this.types.findIndex(
              (t: any) => getTypeBucket(t) === 'buffer'
            );
            if (bufIndex !== -1) {
              index = bufIndex;
            }
          }
          index ??= this._getIndex(val);
          break;
        case Conversion.FromJSON:
          // Decoding from JSON, we must unwrap the value.
          if (val === null) {
            index = this._getIndex(null);
          } else if (typeof val === 'object') {
            const keys = Object.keys(val);
            if (keys.length === 1) {
              index = this._branchIndices[keys[0]!];
              val = val[keys[0]!];
            }
          }
          break;
        default:
          index = this._getIndex(val);
      }
      if (index === undefined) {
        throwInvalidError(val, this);
      }
    }
    const type = this.types[index];
    if (val === null || wrap === Wrapping.WriteDefault) {
      return type._copy(val, opts);
    }
    switch (coerce) {
      case Conversion.ToJSON: {
        // Encoding to JSON, we wrap the value.
        const obj: Record<string, any> = {};
        obj[type.branchName] = type._copy(val, opts);
        return obj;
      }
      default:
        return type._copy(val, opts);
    }
  }

  override compare(val1: any, val2: any): any {
    const index1 = this._getIndex(val1);
    const index2 = this._getIndex(val2);
    if (index1 === undefined) {
      return throwInvalidError(val1, this);
    } else if (index2 === undefined) {
      return throwInvalidError(val2, this);
    } else if (index1 === index2) {
      return this.types[index1].compare(val1, val2);
    }
    return utils.compare(index1, index2);
  }

  override random(): any {
    const index = RANDOM.nextInt(this.types.length);
    return this.types[index].random();
  }
}

Object.defineProperty(UnwrappedUnionType.prototype, 'typeName', {
  value: 'union:unwrapped',
});

/**
 * Compatible union type.
 *
 * Values of this type are represented in memory similarly to their JSON
 * representation (i.e. inside an object with single key the name of the
 * contained type).
 *
 * This is not ideal, but is the most efficient way to unambiguously support
 * all unions. Here are a few reasons why the wrapping object is necessary:
 *
 * + Unions with multiple number types would have undefined behavior, unless
 *   numbers are wrapped (either everywhere, leading to large performance and
 *   convenience costs; or only when necessary inside unions, making it hard to
 *   understand when numbers are wrapped or not).
 * + Fixed types would have to be wrapped to be distinguished from bytes.
 * + Using record's constructor names would work (after a slight change to use
 *   the fully qualified name), but would mean that generic objects could no
 *   longer be valid records (making it inconvenient to do simple things like
 *   creating new records).
 */
class WrappedUnionType extends UnionType {
  declare _branchIndices: any;
  declare types: any;

  constructor(schema?: any, opts?: any) {
    super(schema, opts);
    Object.freeze(this);
  }

  override _check(
    val: any,
    flags?: number,
    hook?: CheckHook,
    path?: string[]
  ): any {
    let b = false;
    if (val === null) {
      // Shortcut type lookup in this case.
      b = this._branchIndices['null'] !== undefined;
    } else if (typeof val == 'object') {
      const keys = Object.keys(val);
      if (keys.length === 1) {
        // We require a single key here to ensure that writes are correct and
        // efficient as soon as a record passes this check.
        const name = keys[0]!;
        const index = this._branchIndices[name];
        if (index !== undefined) {
          if (hook) {
            // Slow path.
            path!.push(name);
            b = this.types[index]._check(val[name], flags, hook, path);
            path!.pop();
            return b;
          }
          return this.types[index]._check(val[name], flags);
        }
      }
    }
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): any {
    const type = this.types[tap.readLong()];
    if (!type) {
      throw new Error('invalid union index');
    }
    const Branch = type._branchConstructor;
    if (Branch === null) {
      return null;
    }
    return new Branch(type._read(tap));
  }

  override _write(tap: Tap, val: any): void {
    let index;
    if (val === null) {
      index = this._branchIndices['null'];
      if (index === undefined) {
        throwInvalidError(val, this);
      }
      tap.writeLong(index);
    } else {
      const keys = Object.keys(val);
      let name;
      if (keys.length === 1) {
        name = keys[0]!;
        index = this._branchIndices[name];
      }
      if (index === undefined) {
        throwInvalidError(val, this);
      }
      tap.writeLong(index);
      this.types[index]._write(tap, val[name!]);
    }
  }

  override _update(resolver: any, type: any, opts?: any): void {
    for (let i = 0, l = this.types.length; i < l; i++) {
      let typeResolver;
      try {
        typeResolver = this.types[i].createResolver(type, opts);
      } catch {
        continue;
      }
      const Branch = this.types[i]._branchConstructor;
      if (Branch) {
        // The loop exits after the first function is created.
        resolver._read = function (tap: Tap): any {
          return new Branch(typeResolver._read(tap));
        };
      } else {
        resolver._read = function (): null {
          return null;
        };
      }
      return;
    }
  }

  override _copy(val: any, opts?: CopyOptions): any {
    const wrap = opts?.wrap;
    if (wrap === Wrapping.ReadDefault) {
      const firstType = this.types[0];
      // Promote into first type (used for schema defaults).
      if (val === null && firstType.typeName === 'null') {
        return null;
      }
      return new firstType._branchConstructor(firstType._copy(val, opts));
    }
    if (val === null && this._branchIndices['null'] !== undefined) {
      return null;
    }

    let i, l, obj;
    if (typeof val == 'object') {
      const keys = Object.keys(val);
      if (keys.length === 1) {
        const name = keys[0]!;
        i = this._branchIndices[name];
        if (i === undefined && opts?.qualifyNames) {
          // We are a bit more flexible than in `_check` here since we have
          // to deal with other serializers being less strict, so we fall
          // back to looking up unqualified names.
          let j, type;
          for (j = 0, l = this.types.length; j < l; j++) {
            type = this.types[j];
            if (type.name && name === utils.unqualify(type.name)) {
              i = j;
              break;
            }
          }
        }
        if (i !== undefined) {
          obj = this.types[i]._copy(val[name], opts);
        }
      }
    }
    if (wrap === Wrapping.Promote && obj === undefined) {
      // Try promoting into first match (convenience, slow).
      i = 0;
      l = this.types.length;
      while (i < l && obj === undefined) {
        try {
          obj = this.types[i]._copy(val, opts);
        } catch {
          i++;
        }
      }
    }
    if (obj !== undefined) {
      if (wrap === Wrapping.WriteDefault) {
        return obj;
      }
      if (opts?.coerce === Conversion.ToJSON) {
        return {[this.types[i].branchName]: obj};
      }
      return new this.types[i]._branchConstructor(obj);
    }
    return throwInvalidError(val, this);
  }

  override compare(val1: any, val2: any): any {
    const name1 = val1 === null ? 'null' : Object.keys(val1)[0]!;
    const name2 = val2 === null ? 'null' : Object.keys(val2)[0]!;
    const index = this._branchIndices[name1];
    if (name1 === name2) {
      return name1 === 'null'
        ? 0
        : this.types[index].compare(val1[name1], val2[name1]);
    }
    return utils.compare(index, this._branchIndices[name2]);
  }

  override random(): any {
    const index = RANDOM.nextInt(this.types.length);
    const type = this.types[index];
    const Branch = type._branchConstructor;
    if (!Branch) {
      return null;
    }
    return new Branch(type.random());
  }
}

Object.defineProperty(WrappedUnionType.prototype, 'typeName', {
  value: 'union:wrapped',
});

/**
 * Avro enum type.
 *
 * Represented as strings (with allowed values from the set of symbols). Using
 * integers would be a reasonable option, but the performance boost is arguably
 * offset by the legibility cost and the extra deviation from the JSON encoding
 * convention.
 *
 * An integer representation can still be used (e.g. for compatibility with
 * TypeScript `enum`s) by overriding the `EnumType` with a `LongType` (e.g. via
 * `parse`'s registry).
 */
class EnumType extends RealType {
  declare symbols: any;
  declare _indices: any;
  declare default: any;

  declare readonly name: string | undefined;

  constructor(schema?: any, opts?: any) {
    super(schema, opts);
    if (!Array.isArray(schema.symbols) || !schema.symbols.length) {
      throw new Error(`invalid enum symbols: ${j(schema.symbols)}`);
    }
    this.symbols = Object.freeze(schema.symbols.slice());
    this._indices = {};
    this.symbols.forEach(function (this: any, symbol: any, i: any): void {
      if (!utils.isValidName(symbol)) {
        throw new Error(`invalid ${this} symbol: ${j(symbol)}`);
      }
      if (this._indices[symbol] !== undefined) {
        throw new Error(`duplicate ${this} symbol: ${j(symbol)}`);
      }
      this._indices[symbol] = i;
    }, this);
    this.default = schema.default;
    if (
      this.default !== undefined &&
      this._indices[this.default] === undefined
    ) {
      throw new Error(`invalid ${this} default: ${j(this.default)}`);
    }
    this._branchConstructor = this._createBranchConstructor();
    Object.freeze(this);
  }

  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = this._indices[val] !== undefined;
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): any {
    const index = tap.readLong();
    const symbol = this.symbols[index];
    if (symbol === undefined) {
      throw new Error(`invalid ${this.name} enum index: ${index}`);
    }
    return symbol;
  }

  override _skip(tap: Tap): void {
    tap.skipLong();
  }

  override _write(tap: Tap, val: any): void {
    const index = this._indices[val];
    if (index === undefined) {
      throwInvalidError(val, this);
    }
    tap.writeLong(index);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchLong(tap2);
  }

  override compare(val1: any, val2: any): number {
    return utils.compare(this._indices[val1], this._indices[val2]);
  }

  override _update(resolver: any, type: any, opts?: any): void {
    const symbols = this.symbols;
    if (
      type.typeName === 'enum' &&
      hasCompatibleName(this, type, !opts.ignoreNamespaces) &&
      (type.symbols.every((s: any) => {
        return ~symbols.indexOf(s);
      }) ||
        this.default !== undefined)
    ) {
      resolver.symbols = type.symbols.map(function (this: any, s: any): any {
        return this._indices[s] === undefined ? this.default : s;
      }, this);
      resolver._read = type._read;
    }
  }

  override _copy(val: any): any {
    this._check(val, undefined, throwInvalidError);
    return val;
  }

  override _deref(schema?: any): void {
    schema.symbols = this.symbols;
  }

  override random(): any {
    return RANDOM.choice(this.symbols);
  }
}

Object.defineProperty(EnumType.prototype, 'typeName', {value: 'enum'});

/** Avro fixed type. Represented simply as a `Uint8Array`. */
class FixedType extends RealType {
  declare size: any;

  constructor(schema?: any, opts?: any) {
    super(schema, opts);
    if (schema.size !== (schema.size | 0) || schema.size < 0) {
      throw new Error(`invalid ${this.branchName} size`);
    }
    this.size = schema.size | 0;
    this._branchConstructor = this._createBranchConstructor();
    Object.freeze(this);
  }

  override _check(val: any, _flags?: number, hook?: CheckHook): boolean {
    const b = isBufferLike(val) && val.length === this.size;
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): Uint8Array<ArrayBufferLike> | undefined {
    return tap.readFixed(this.size);
  }

  override _skip(tap: Tap): void {
    tap.skipFixed(this.size);
  }

  override _write(tap: Tap, val: any): void {
    if (!isBufferLike(val) || val.length !== this.size) {
      throwInvalidError(val, this);
    }
    tap.writeFixed(val, this.size);
  }

  override _match(tap1: Tap, tap2: Tap): number {
    return tap1.matchFixed(tap2, this.size);
  }

  override _update(resolver: any, type: any, opts?: any): void {
    if (
      type.typeName === 'fixed' &&
      this.size === type.size &&
      hasCompatibleName(this, type, !opts.ignoreNamespaces)
    ) {
      resolver.size = this.size;
      resolver._read = this._read;
    }
  }

  override _deref(schema?: any): void {
    schema.size = this.size;
  }

  override random(): Uint8Array<ArrayBuffer> {
    return RANDOM.nextBuffer(this.size);
  }
}

FixedType.prototype._copy = BytesType.prototype._copy;

FixedType.prototype.compare = utils.bufCompare;

Object.defineProperty(FixedType.prototype, 'typeName', {value: 'fixed'});

/** Avro map. Represented as vanilla objects. */
class MapType extends RealType {
  declare valuesType: any;

  constructor(schema?: any, opts?: any) {
    super(undefined, opts);
    if (!schema.values) {
      throw new Error(`missing map values: ${j(schema)}`);
    }
    this.valuesType = RealType.forSchema(schema.values, child(opts, '*'));
    this._branchConstructor = this._createBranchConstructor();
    Object.freeze(this);
  }

  override _check(
    val: any,
    flags?: number,
    hook?: CheckHook,
    path?: string[]
  ): boolean {
    if (!val || typeof val != 'object' || Array.isArray(val)) {
      if (hook) {
        hook(val, this);
      }
      return false;
    }

    const keys = Object.keys(val);
    let b = true;
    if (hook) {
      // Slow path.
      const j = path!.length;
      path!.push('');
      for (let i = 0, l = keys.length; i < l; i++) {
        const key = (path![j] = keys[i]!);
        if (!this.valuesType._check(val[key], flags, hook, path)) {
          b = false;
        }
      }
      path!.pop();
    } else {
      for (let i = 0, l = keys.length; i < l; i++) {
        if (!this.valuesType._check(val[keys[i]!], flags)) {
          return false;
        }
      }
    }
    return b;
  }

  override _read(tap: Tap): Record<string, any> {
    const values = this.valuesType;
    const val: Record<string, any> = {};
    let n;
    while ((n = readBlockCount(tap))) {
      while (n--) {
        const key = tap.readString();
        if (!tap.isValid()) {
          return val;
        }
        val[key!] = values._read(tap);
        if (!tap.isValid()) {
          return val;
        }
      }
    }
    return val;
  }

  override _skip(tap: Tap): void {
    const values = this.valuesType;
    let n;
    while ((n = readBlockCount(tap, true))) {
      while (n--) {
        tap.skipString();
        if (!tap.isValid()) {
          return;
        }
        values._skip(tap);
        if (!tap.isValid()) {
          return;
        }
      }
    }
  }

  override _write(tap: Tap, val: any): void {
    if (!val || typeof val != 'object' || Array.isArray(val)) {
      throwInvalidError(val, this);
    }

    const values = this.valuesType;
    const keys = Object.keys(val);
    const n = keys.length;
    if (n) {
      tap.writeLong(n);
      for (let i = 0; i < n; i++) {
        const key = keys[i]!;
        tap.writeString(key);
        values._write(tap, val[key]);
      }
    }
    tap.writeLong(0);
  }

  override _match(): never {
    throw new Error('maps cannot be compared');
  }

  override _update(rsv: any, type: any, opts?: any): void {
    if (type.typeName === 'map') {
      rsv.valuesType = this.valuesType.createResolver(type.valuesType, opts);
      rsv._read = this._read;
    }
  }

  override _copy(val: any, opts?: CopyOptions): Record<string, any> {
    if (val && typeof val == 'object' && !Array.isArray(val)) {
      const values = this.valuesType;
      const keys = Object.keys(val);
      const copy: Record<string, any> = {};
      for (let i = 0, l = keys.length; i < l; i++) {
        const key = keys[i]!;
        copy[key] = values._copy(val[key], opts);
      }
      return copy;
    }
    return throwInvalidError(val, this);
  }

  override random(): Record<string, any> {
    const val: Record<string, any> = {};
    for (let i = 0, l = RANDOM.nextInt(10); i < l; i++) {
      val[RANDOM.nextString(RANDOM.nextInt(20))] = this.valuesType.random();
    }
    return val;
  }

  override _deref(schema: any, derefed: any, opts?: any): void {
    schema.values = this.valuesType._attrs(derefed, opts);
  }
}

MapType.prototype.compare = MapType.prototype._match;

Object.defineProperty(MapType.prototype, 'typeName', {value: 'map'});

/** Avro array. Represented as vanilla arrays. */
class ArrayType extends RealType {
  declare itemsType: any;

  constructor(schema?: any, opts?: any) {
    super(undefined, opts);
    if (!schema.items) {
      throw new Error(`missing array items: ${j(schema)}`);
    }
    this.itemsType = RealType.forSchema(schema.items, child(opts, '*'));
    this._branchConstructor = this._createBranchConstructor();
    Object.freeze(this);
  }

  override _check(
    val: any,
    flags?: number,
    hook?: CheckHook,
    path?: string[]
  ): boolean {
    if (!Array.isArray(val)) {
      if (hook) {
        hook(val, this);
      }
      return false;
    }
    const items = this.itemsType;
    let b = true;
    if (hook) {
      // Slow path.
      const j = path!.length;
      path!.push('');
      for (let i = 0, l = val.length; i < l; i++) {
        path![j] = '' + i;
        if (!items._check(val[i], flags, hook, path)) {
          b = false;
        }
      }
      path!.pop();
    } else {
      for (let i = 0, l = val.length; i < l; i++) {
        if (!items._check(val[i], flags)) {
          return false;
        }
      }
    }
    return b;
  }

  override _read(tap: Tap): any[] {
    const items = this.itemsType;
    let i = 0;
    let val, n;
    while ((n = readBlockCount(tap))) {
      // Initializing the array on the first batch gives a ~10% speedup. See
      // https://github.com/mtth/avsc/pull/338 for more context.
      val = val || new Array(Math.min(n, tap.length - tap.pos));
      while (n--) {
        val[i++] = items._read(tap);
        if (!tap.isValid()) {
          return val;
        }
      }
    }
    return val || [];
  }

  override _skip(tap: Tap): void {
    const items = this.itemsType;
    let n;
    while ((n = readBlockCount(tap, true))) {
      while (n--) {
        items._skip(tap);
        if (!tap.isValid()) {
          return;
        }
      }
    }
  }

  override _write(tap: Tap, val: any): void {
    if (!Array.isArray(val)) {
      throwInvalidError(val, this);
    }
    const items = this.itemsType;
    const n = val.length;
    if (n) {
      tap.writeLong(n);
      for (let i = 0; i < n; i++) {
        items._write(tap, val[i]);
      }
    }
    tap.writeLong(0);
  }

  override _match(tap1: Tap, tap2: Tap): any {
    let n1 = readBlockCount(tap1);
    let n2 = readBlockCount(tap2);
    while (n1 && n2) {
      const f = this.itemsType._match(tap1, tap2);
      if (!tap1.isValid() || !tap2.isValid()) {
        throw new Error('truncated buffer');
      }
      if (f) {
        return f;
      }
      if (!--n1) {
        n1 = readBlockCount(tap1);
      }
      if (!--n2) {
        n2 = readBlockCount(tap2);
      }
    }
    if (!tap1.isValid() || !tap2.isValid()) {
      throw new Error('truncated buffer');
    }
    return utils.compare(n1, n2);
  }

  override _update(resolver: any, type: any, opts?: any): void {
    if (type.typeName === 'array') {
      resolver.itemsType = this.itemsType.createResolver(type.itemsType, opts);
      resolver._read = this._read;
    }
  }

  override _copy(val: any, opts?: CopyOptions): any[] {
    if (!Array.isArray(val)) {
      throwInvalidError(val, this);
    }
    const items = new Array(val.length);
    for (let i = 0, l = val.length; i < l; i++) {
      items[i] = this.itemsType._copy(val[i], opts);
    }
    return items;
  }

  override _deref(schema: any, derefed: any, opts?: any): void {
    schema.items = this.itemsType._attrs(derefed, opts);
  }

  override compare(val1: any, val2: any): any {
    const n1 = val1.length;
    const n2 = val2.length;
    let f;
    for (let i = 0, l = Math.min(n1, n2); i < l; i++) {
      if ((f = this.itemsType.compare(val1[i], val2[i]))) {
        return f;
      }
    }
    return utils.compare(n1, n2);
  }

  override random(): any[] {
    const arr = [];
    for (let i = 0, l = RANDOM.nextInt(10); i < l; i++) {
      arr.push(this.itemsType.random());
    }
    return arr;
  }
}

Object.defineProperty(ArrayType.prototype, 'typeName', {value: 'array'});

/**
 * Avro record.
 *
 * Values are represented as instances of a programmatically generated
 * constructor (similar to a "specific record"), available via the
 * `getRecordConstructor` method. This "specific record class" gives
 * significant speedups over using generics objects.
 *
 * Note that vanilla objects are still accepted as valid as long as their
 * fields match (this makes it much more convenient to do simple things like
 * update nested records).
 *
 * This type is also used for errors (similar, except for the extra `Error`
 * constructor call) and for messages (see comment below).
 */
class RecordType extends RealType {
  declare _fieldsByName: any;
  declare fields: any;

  readonly _isError: boolean;
  declare recordConstructor: any;
  declare readonly name: string | undefined;

  constructor(schema?: any, opts?: any) {
    opts = Object.assign({}, opts);

    if (schema.namespace !== undefined) {
      opts.namespace = schema.namespace;
    } else if (schema.name) {
      // Fully qualified names' namespaces are used when no explicit namespace
      // attribute was specified.
      const ns = utils.impliedNamespace(schema.name);
      if (ns !== undefined) {
        opts.namespace = ns;
      }
    }
    super(schema, opts);

    if (!Array.isArray(schema.fields)) {
      throw new Error(`non-array record fields: ${j(schema.fields)}`);
    }
    if (
      utils.hasDuplicates(schema.fields, (f: any) => {
        return f.name;
      })
    ) {
      throw new Error(`duplicate field name:${j(schema.fields)}`);
    }
    this._fieldsByName = {};
    this.fields = Object.freeze(
      schema.fields.map(function (this: any, f: any): Field {
        const field = new Field(f, opts);
        this._fieldsByName[field.name] = field;
        return field;
      }, this)
    );
    this._branchConstructor = this._createBranchConstructor();
    this._isError = schema.type === 'error';
    this.recordConstructor = this._createConstructor(opts.errorStackTraces);
    this._read = this._createReader();
    this._skip = this._createSkipper();
    this._write = this._createWriter();
    this._check = this._createChecker();

    Object.freeze(this);
  }

  _getConstructorName(): string {
    return this.name
      ? utils.capitalize(utils.unqualify(this.name))
      : this._isError
        ? 'Error$'
        : 'Record$';
  }

  _createConstructor(errorStack?: boolean): any {
    const outerArgs = [];
    const innerArgs = [];
    const ds = []; // Defaults.
    let innerBody = '';
    let stackField;
    for (let i = 0, l = this.fields.length; i < l; i++) {
      const field = this.fields[i];
      const defaultValue = field.defaultValue;
      const hasDefault = defaultValue() !== undefined;
      const name = field.name;
      if (
        errorStack &&
        this._isError &&
        name === 'stack' &&
        RealType.isType(field.type, 'string') &&
        !hasDefault
      ) {
        // We keep track of whether we've encountered a valid stack field (in
        // particular, without a default) to populate a stack trace below.
        stackField = field;
      }
      innerArgs.push('v' + i);
      innerBody += '  ';
      if (!hasDefault) {
        innerBody += 'this.' + name + ' = v' + i + ';\n';
      } else {
        innerBody += 'if (v' + i + ' === undefined) { ';
        innerBody += 'this.' + name + ' = d' + ds.length + '(); ';
        innerBody += '} else { this.' + name + ' = v' + i + '; }\n';
        outerArgs.push('d' + ds.length);
        ds.push(defaultValue);
      }
    }
    if (stackField) {
      // We should populate a stack trace.
      innerBody += '  if (this.stack === undefined) { ';
      /* istanbul ignore else */
      if (typeof Error.captureStackTrace == 'function') {
        // v8 runtimes, the easy case.
        innerBody += 'Error.captureStackTrace(this, this.constructor);';
      } else {
        // A few other runtimes (e.g. SpiderMonkey), might not work everywhere.
        innerBody += 'this.stack = Error().stack;';
      }
      innerBody += ' }\n';
    }
    let outerBody = 'return function ' + this._getConstructorName() + '(';
    outerBody += innerArgs.join() + ') {\n' + innerBody + '};';

    const Record = new Function(outerArgs.join(), outerBody)(...ds);
    if (this._isError) {
      Record.prototype = Object.create(Error.prototype, {
        constructor: {
          value: Record,
          enumerable: false,
          writable: true,
          configurable: true,
        },
      });
      Record.prototype.name = this._getConstructorName();
    }
    return Record;
  }

  _createChecker(): any {
    const names = [];
    const values = [];
    const name = this._getConstructorName();
    let body = 'return function check' + name + '(v, f, h, p) {\n';
    body += '  if (\n';
    body += '    v === null ||\n';
    body += "    typeof v != 'object' ||\n";
    body += '    (f && !this._checkFields(v))\n';
    body += '  ) {\n';
    body += '    if (h) { h(v, this); }\n';
    body += '    return false;\n';
    body += '  }\n';
    if (!this.fields.length) {
      // Special case, empty record. We handle this directly.
      body += '  return true;\n';
    } else {
      let field;
      for (let i = 0, l = this.fields.length; i < l; i++) {
        field = this.fields[i];
        names.push('t' + i);
        values.push(field.type);
        if (field.defaultValue() !== undefined) {
          body += '  var v' + i + ' = v.' + field.name + ';\n';
        }
      }
      body += '  if (h) {\n';
      body += '    var b = 1;\n';
      body += '    var j = p.length;\n';
      body += "    p.push('');\n";
      for (let i = 0, l = this.fields.length; i < l; i++) {
        field = this.fields[i];
        body += "    p[j] = '" + field.name + "';\n";
        body += '    b &= ';
        if (field.defaultValue() === undefined) {
          body += 't' + i + '._check(v.' + field.name + ', f, h, p);\n';
        } else {
          body += 'v' + i + ' === undefined || ';
          body += 't' + i + '._check(v' + i + ', f, h, p);\n';
        }
      }
      body += '    p.pop();\n';
      body += '    return !!b;\n';
      body += '  } else {\n    return (\n      ';
      body += this.fields
        .map((field: any, i: any) => {
          return field.defaultValue() === undefined
            ? 't' + i + '._check(v.' + field.name + ', f)'
            : '(v' + i + ' === undefined || t' + i + '._check(v' + i + ', f))';
        })
        .join(' &&\n      ');
      body += '\n    );\n  }\n';
    }
    body += '};';

    return new Function(names.join(), body)(...values);
  }

  _createReader(): any {
    const names = [];
    const values = [this.recordConstructor];
    for (let i = 0, l = this.fields.length; i < l; i++) {
      names.push('t' + i);
      values.push(this.fields[i].type);
    }
    const name = this._getConstructorName();
    let body = 'return function read' + name + '(t) {\n';
    body += '  return new ' + name + '(\n    ';
    body += names
      .map((s) => {
        return s + '._read(t)';
      })
      .join(',\n    ');
    body += '\n  );\n};';
    names.unshift(name);
    // We can do this since the JS spec guarantees that function arguments are
    // evaluated from left to right.

    return new Function(names.join(), body)(...values);
  }

  _createSkipper(): any {
    const args = [];
    let body = 'return function skip' + this._getConstructorName() + '(t) {\n';
    const values = [];
    for (let i = 0, l = this.fields.length; i < l; i++) {
      args.push('t' + i);
      values.push(this.fields[i].type);
      body += '  t' + i + '._skip(t);\n';
    }
    body += '}';

    return new Function(args.join(), body)(...values);
  }

  _createWriter(): any {
    // We still do default handling here, in case a normal JS object is passed.
    const args = [];
    const name = this._getConstructorName();
    let body = 'return function write' + name + '(t, v) {\n';
    const values = [];
    for (let i = 0, l = this.fields.length; i < l; i++) {
      const field = this.fields[i];
      args.push('t' + i);
      values.push(field.type);
      body += '  ';
      if (field.defaultValue() === undefined) {
        body += 't' + i + '._write(t, v.' + field.name + ');\n';
      } else {
        const value = field.type.binaryEncode(field.defaultValue());
        args.push('d' + i);
        values.push(value);
        body += 'var v' + i + ' = v.' + field.name + ';\n';
        body += 'if (v' + i + ' === undefined) {\n';
        body += '    t.writeFixed(d' + i + ', ' + value.length + ');\n';
        body += '  } else {\n    t' + i + '._write(t, v' + i + ');\n  }\n';
      }
    }
    body += '}';

    return new Function(args.join(), body)(...values);
  }

  override _update(resolver: any, type: any, opts?: any): void {
    if (!hasCompatibleName(this, type, !opts.ignoreNamespaces)) {
      throw new Error(`no alias found for ${type.name}`);
    }

    const rFields = this.fields;
    const wFields = type.fields;
    const wFieldsMap = utils.toMap(wFields, (f: any) => {
      return f.name;
    });

    const innerArgs = []; // Arguments for reader constructor.
    const resolvers: Record<string, any> = {}; // Resolvers keyed by writer field name.
    for (const field of rFields) {
      const names = getAliases(field);
      const matches = [];
      for (const name of names) {
        if (wFieldsMap[name]) {
          matches.push(name);
        }
      }
      if (matches.length > 1) {
        throw new Error(
          `ambiguous aliasing for ${type.name}.${field.name} (${matches.join(', ')})`
        );
      }
      if (!matches.length) {
        if (field.defaultValue() === undefined) {
          throw new Error(
            `no matching field for default-less ${type.name}.${field.name}`
          );
        }
        innerArgs.push('undefined');
      } else {
        const name = matches[0]!;
        const fieldResolver = {
          resolver: field.type.createResolver(wFieldsMap[name].type, opts),
          name: '_' + field.name, // Reader field name.
        };
        if (!resolvers[name]) {
          resolvers[name] = [fieldResolver];
        } else {
          resolvers[name].push(fieldResolver);
        }
        innerArgs.push(fieldResolver.name);
      }
    }

    // See if we can add a bypass for unused fields at the end of the record.
    let lazyIndex = -1;
    let i = wFields.length;
    while (i && resolvers[wFields[--i].name] === undefined) {
      lazyIndex = i;
    }

    const uname = this._getConstructorName();
    const args = [uname];
    const values = [this.recordConstructor];
    let body = '  return function read' + uname + '(t, b) {\n';
    for (let i = 0; i < wFields.length; i++) {
      if (i === lazyIndex) {
        body += '  if (!b) {\n';
      }
      const field = type.fields[i];
      const name = field.name;
      if (resolvers[name] === undefined) {
        body += ~lazyIndex && i >= lazyIndex ? '    ' : '  ';
        args.push('r' + i);
        values.push(field.type);
        body += 'r' + i + '._skip(t);\n';
      } else {
        let j = resolvers[name].length;
        while (j--) {
          body += ~lazyIndex && i >= lazyIndex ? '    ' : '  ';
          args.push('r' + i + 'f' + j);
          const fieldResolver = resolvers[name][j];
          values.push(fieldResolver.resolver);
          body += 'var ' + fieldResolver.name + ' = ';
          body += 'r' + i + 'f' + j + '._' + (j ? 'peek' : 'read') + '(t);\n';
        }
      }
    }
    if (~lazyIndex) {
      body += '  }\n';
    }
    body += '  return new ' + uname + '(' + innerArgs.join() + ');\n};';

    resolver._read = new Function(args.join(), body)(...values);
  }

  override _match(tap1: Tap, tap2: Tap): any {
    const fields = this.fields;
    for (let i = 0, l = fields.length; i < l; i++) {
      const field = fields[i];
      let order = field._order;
      const type = field.type;
      if (order) {
        order *= type._match(tap1, tap2);
        if (order) {
          return order;
        }
      } else {
        type._skip(tap1);
        type._skip(tap2);
      }
    }
    return 0;
  }

  _checkFields(obj: any): boolean {
    const keys = Object.keys(obj);
    for (let i = 0, l = keys.length; i < l; i++) {
      if (!this._fieldsByName[keys[i]!]) {
        return false;
      }
    }
    return true;
  }

  override _copy(val: any, opts?: CopyOptions): any {
    const hook = opts && opts.fieldHook;
    const values: unknown[] = [];
    for (let i = 0, l = this.fields.length; i < l; i++) {
      const field = this.fields[i];
      let value = val[field.name];
      if (
        value === undefined &&
        Object.prototype.hasOwnProperty.call(field, 'defaultValue')
      ) {
        value = field.defaultValue();
        if (opts?.coerce === Conversion.FromJSON) {
          values.push(value);
          continue;
        }
      }
      if ((opts && !opts.skip) || value !== undefined) {
        value = field.type._copy(value, opts);
      }
      if (hook) {
        value = hook(field, value, this);
      }
      values.push(value);
    }
    if (opts?.coerce === Conversion.ToJSON) {
      return recordJSON(this.fields, values, opts);
    }
    const Record = this.recordConstructor;
    return new Record(...values);
  }

  override _deref(schema: any, derefed: any, opts?: any): void {
    schema.fields = this.fields.map((field: any) => {
      const fieldType = field.type;
      const fieldSchema: Record<string, any> = {
        name: field.name,
        type: fieldType._attrs(derefed, opts),
      };
      if (opts.exportAttrs) {
        const val = field.defaultValue();
        if (val !== undefined) {
          // We must both unwrap all unions and coerce buffers to strings.
          fieldSchema['default'] = toDefault(fieldType, val);
        }
        const fieldOrder = field.order;
        if (fieldOrder !== 'ascending') {
          fieldSchema.order = fieldOrder;
        }
        const fieldAliases = field.aliases;
        if (fieldAliases.length) {
          fieldSchema.aliases = fieldAliases;
        }
        const fieldDoc = field.doc;
        if (fieldDoc !== undefined) {
          fieldSchema.doc = fieldDoc;
        }
      }
      return fieldSchema;
    });
  }

  override compare(val1: any, val2: any): any {
    const fields = this.fields;
    for (let i = 0, l = fields.length; i < l; i++) {
      const field = fields[i];
      const name = field.name;
      let order = field._order;
      const type = field.type;
      if (order) {
        order *= type.compare(val1[name], val2[name]);
        if (order) {
          return order;
        }
      }
    }
    return 0;
  }

  override random(): any {
    const fields = this.fields.map((f: any) => {
      return f.type.random();
    });
    const Record = this.recordConstructor;
    return new Record(...fields);
  }

  field(name: any): any {
    return this._fieldsByName[name];
  }

  override get typeName(): 'error' | 'record' {
    return this._isError ? 'error' : 'record';
  }
}

/** Derived type abstract class. */
class LogicalType extends RealType {
  readonly _logicalTypeName: string;
  declare _underlyingType: any;

  constructor(schema?: any, opts?: any) {
    super();
    this._logicalTypeName = schema.logicalType;
    this._underlyingType = RealType.forSchema(
      schema,
      context({...opts, [logical]: this})
    );
    // We create a separate branch constructor for logical types to keep them
    // monomorphic.
    if (RealType.isType(this.underlyingType, 'union')) {
      this._branchConstructor = this.underlyingType._branchConstructor;
    } else {
      this._branchConstructor = this.underlyingType._createBranchConstructor();
    }
    // We don't freeze derived types to allow arbitrary properties. Implementors
    // can still do so in the subclass' constructor at their convenience.
  }

  override get typeName(): string {
    return 'logical:' + this._logicalTypeName;
  }

  get underlyingType(): any {
    return this._underlyingType;
  }

  override _read(tap: Tap): any {
    return this._fromValue(this.underlyingType._read(tap));
  }

  override _write(tap: Tap, any: any): void {
    this.underlyingType._write(tap, this._toValue(any));
  }

  override _check(
    any: any,
    flags?: number,
    hook?: CheckHook,
    path?: string[]
  ): any {
    let val;
    try {
      val = this._toValue(any);
    } catch {
      // Handled below.
    }
    if (val === undefined) {
      if (hook) {
        hook(any, this);
      }
      return false;
    }
    return this.underlyingType._check(val, flags, hook, path);
  }

  override _copy(any: any, opts?: CopyOptions): any {
    const type = this.underlyingType;
    switch (opts?.coerce) {
      case Conversion.ToJSON: // To string.
        return type._copy(this._toValue(any), opts);
      case Conversion.FromJSON: // From string.
        return this._fromValue(type._copy(any, opts));
      default: // Normal copy.
        return this._fromValue(type._copy(this._toValue(any), opts));
    }
  }

  override _update(resolver: any, type: any, opts?: any): void {
    const _fromValue = this._resolve(type, opts);
    if (_fromValue) {
      resolver._read = function (tap: Tap): any {
        return _fromValue(type._read(tap));
      };
    }
  }

  override compare(obj1: any, obj2: any): any {
    const val1 = this._toValue(obj1);
    const val2 = this._toValue(obj2);
    return this.underlyingType.compare(val1, val2);
  }

  override random(): any {
    return this._fromValue(this.underlyingType.random());
  }

  override _deref(schema: any, derefed: any, opts?: any): any {
    const type = this.underlyingType;
    const isVisited = type.name !== undefined && derefed[type.name];
    schema = type._attrs(derefed, opts);
    if (!isVisited && opts.exportAttrs) {
      if (typeof schema == 'string') {
        schema = {type: schema};
      }
      schema.logicalType = this._logicalTypeName;
      this._export(schema);
    }
    return schema;
  }

  override _skip(tap: Tap): void {
    this.underlyingType._skip(tap);
  }

  // Unlike the other methods below, `_export` has a reasonable default which we
  // can provide (not exporting anything).
  _export(_schema: unknown): void {}

  // Methods to be implemented.
  _fromValue(..._args: any[]): any {
    utils.abstractFunction();
  }
  _toValue(..._args: any[]): any {
    utils.abstractFunction();
  }
  _resolve(..._args: any[]): any {
    utils.abstractFunction();
  }
}

// General helpers.

/**
 * Customizable long.
 *
 * This allows support of arbitrarily large long (e.g. larger than
 * `Number.MAX_SAFE_INTEGER`). See `LongType.__with` method above. Note that we
 * can't use a logical type because we need a "lower-level" hook here: passing
 * through through the standard long would cause a loss of precision.
 */
class AbstractLongType extends LongType {
  readonly _noUnpack: boolean;
  declare _concreteTypeName: any;

  constructor(noUnpack?: boolean) {
    super(true);
    this._noUnpack = !!noUnpack;
  }

  override _check(val: any, _flags?: number, hook?: CheckHook): any {
    const b = this._isValid(val);
    if (!b && hook) {
      hook(val, this);
    }
    return b;
  }

  override _read(tap: Tap): any {
    let buf;
    if (this._noUnpack) {
      const pos = tap.pos;
      tap.skipLong();
      buf = tap.subarray(pos, tap.pos);
    } else {
      buf = tap.unpackLongBytes();
    }
    if (tap.isValid()) {
      return this._fromBuffer(buf);
    }
    return undefined;
  }

  override _write(tap: Tap, val: any): void {
    if (!this._isValid(val)) {
      throwInvalidError(val, this);
    }
    const buf = this._toBuffer(val);
    if (this._noUnpack) {
      tap.writeFixed(buf);
    } else {
      tap.packLongBytes(buf);
    }
  }

  override _copy(val: any, opts?: CopyOptions): any {
    switch (opts?.coerce) {
      case Conversion.ToJSON: // To string.
        return this._toJSON(val);
      case Conversion.FromJSON: // From string.
        return this._fromJSON(val);
      default: // Normal copy.
        // Slow but guarantees most consistent results. Faster alternatives
        // would require assumptions on the long class used (e.g. immutability).
        return this._fromJSON(this._toJSON(val));
    }
  }

  override _deref(): string {
    return 'long';
  }

  override _update(resolver: any, type: any): void {
    const self = this;
    switch (type.typeName) {
      case 'int':
        resolver._read = function (tap: Tap): any {
          return self._fromJSON(type._read(tap));
        };
        break;
      case 'abstract:long':
      case 'long':
        resolver._read = function (tap: Tap): any {
          return self._read(tap);
        };
    }
  }

  override random(): any {
    return this._fromJSON(LongType.prototype.random());
  }

  // Methods to be implemented by the user.
  _fromBuffer(..._args: any[]): any {
    utils.abstractFunction();
  }
  _toBuffer(..._args: any[]): any {
    utils.abstractFunction();
  }
  _fromJSON(..._args: any[]): any {
    utils.abstractFunction();
  }
  _toJSON(..._args: any[]): any {
    utils.abstractFunction();
  }
  _isValid(..._args: any[]): any {
    utils.abstractFunction();
  }
  override compare(): never {
    utils.abstractFunction();
  }
}

Object.defineProperty(AbstractLongType.prototype, 'typeName', {
  value: 'abstract:long',
});
// Must be defined *before* calling the constructor
AbstractLongType.prototype._concreteTypeName = 'long';

/** A record field. */
class Field {
  declare readonly name: string;
  declare type: any;
  declare readonly aliases: string[];
  declare readonly doc: string | undefined;
  readonly _order: number;

  constructor(schema?: any, opts?: any) {
    const name = schema.name;
    if (typeof name != 'string' || !utils.isValidName(name)) {
      throw new Error(`invalid field name: ${name}`);
    }

    this.name = name;
    this.type = RealType.forSchema(schema.type, child(opts, schema.name));
    this.aliases = schema.aliases || [];
    this.doc = schema.doc !== undefined ? '' + schema.doc : undefined;

    this._order = (function (order): 1 | -1 | 0 {
      switch (order) {
        case 'ascending':
          return 1;
        case 'descending':
          return -1;
        case 'ignore':
          return 0;
        default:
          throw new Error(`invalid order: ${j(order)}`);
      }
    })(schema.order === undefined ? 'ascending' : schema.order);

    const value = schema['default'];
    if (value !== undefined) {
      // We need to convert defaults back to a valid format (unions are
      // disallowed in default definitions, only the first type of each union is
      // allowed instead).
      // http://apache-avro.679487.n3.nabble.com/field-union-default-in-Java-td1175327.html
      const type = this.type;
      let val;
      try {
        val = fromDefault(type, value);
      } catch (err) {
        let msg = `incompatible field default ${j(value)} (${(err as Error).message})`;
        if (RealType.isType(type, 'union')) {
          const t = j(type.types[0]);
          msg += `, union defaults must match the first branch's type (${t})`;
        }
        throw Object.assign(new Error(msg), {cause: err});
      }
      // The clone call above will throw an error if the default is invalid.
      if (isPrimitive(type.typeName) && type.typeName !== 'bytes') {
        // These are immutable.
        this.defaultValue = function (): unknown {
          return val;
        };
      } else {
        this.defaultValue = function (): any {
          return type._copy(val);
        };
      }
    }

    Object.freeze(this);
  }

  defaultValue(): void {} // Undefined default.

  get order(): string | undefined {
    return ['descending', 'ignore', 'ascending'][this._order + 1];
  }
}

/**
 * Resolver to read a writer's schema as a new schema.
 *
 * @param readerType {Type} The type to convert to.
 */
class Resolver {
  declare _read: any;
  readonly _writerType: RealType;
  readonly _readerType: RealType;
  declare itemsType: any;
  declare size: any;
  declare symbols: any;
  declare valuesType: any;
  declare _peek: any;

  constructor(readerType: RealType, writerType: RealType) {
    this._writerType = writerType;
    // Add all fields here so that all resolvers share the same hidden class.
    this._readerType = readerType;
    this._read = null;
    this.itemsType = null;
    this.size = 0;
    this.symbols = null;
    this.valuesType = null;
  }

  inspect(): string {
    return '<Resolver>';
  }
}

Resolver.prototype._peek = RealType.prototype._peek;

/** Mutable hash container. */
class Hash {
  hash: string | undefined;

  constructor() {
    this.hash = undefined;
  }
}

/**
 * Read a value from a tap.
 *
 * @param type {Type} The type to decode.
 * @param tap {Tap} The tap to read from. No checks are performed here.
 * @param resolver {Resolver} Optional resolver. It must match the input type.
 * @param lazy {Boolean} Skip trailing fields when using a resolver.
 */
function readValue(type: any, tap: Tap, resolver: any, lazy?: any): any {
  if (resolver) {
    if (resolver._readerType !== type) {
      throw new Error('invalid resolver');
    }
    return resolver._read(tap, lazy);
  }
  return type._read(tap);
}

/**
 * Get all aliases for a type (including its name).
 *
 * @param obj {Type|Object} Typically a type or a field. Its aliases property
 * must exist and be an array.
 */
function getAliases(obj: any): string[] {
  const names: Record<string, any> = {};
  if (obj.name) {
    names[obj.name] = true;
  }
  const aliases = obj.aliases;
  for (let i = 0, l = aliases.length; i < l; i++) {
    names[aliases[i]] = true;
  }
  return Object.keys(names);
}

/** Checks if a type can be read as another based on name resolution rules. */
function hasCompatibleName(reader: any, writer: any, strict: any): boolean {
  if (!writer.name) {
    return true;
  }
  const name = strict ? writer.name : utils.unqualify(writer.name);
  const aliases = getAliases(reader);
  for (let i = 0, l = aliases.length; i < l; i++) {
    let alias = aliases[i];
    if (!strict) {
      alias = utils.unqualify(alias!);
    }
    if (alias === name) {
      return true;
    }
  }
  return false;
}

/**
 * Check whether a type's name is a primitive.
 *
 * @param name {String} Type name (e.g. `'string'`, `'array'`).
 */
function isPrimitive(typeName: string): any {
  // Since we use this module's own `TYPES` object, we can use `instanceof`.
  const type = TYPES[typeName];
  return type && type.prototype instanceof PrimitiveType;
}

/**
 * Return a type's class name from its Avro type name.
 *
 * We can't simply use `constructor.name` since it isn't supported in all
 * browsers.
 *
 * @param typeName {String} Type name.
 */
function getClassName(typeName: string): string {
  if (typeName === 'error') {
    typeName = 'record';
  } else {
    const match = /^([^:]+):(.*)$/.exec(typeName);
    if (match) {
      if (match[1] === 'union') {
        typeName = match[2] + 'Union';
      } else {
        // Logical type.
        typeName = match[1]!;
      }
    }
  }
  return utils.capitalize(typeName) + 'Type';
}

// When skipping, consume sized blocks here and return only the number of
// items which must be skipped individually.
function readBlockCount(tap: Tap, skip?: boolean): number {
  while (true) {
    const n = tap.readLong();
    const len = n < 0 ? tap.readLong() : 0;
    if (!tap.isValid()) {
      return 0;
    }
    const count = Math.abs(n);
    if (!(count <= tap.remainingItems)) {
      throw new Error('collection item limit exceeded');
    }
    tap.remainingItems -= count;
    if (len < 0 || !isSafeLong(len)) {
      throw new Error('invalid collection block size');
    }
    if (!skip || n >= 0) {
      return count;
    }
    tap.skipFixed(len);
    if (!tap.isValid()) {
      return 0;
    }
  }
}

/**
 * Check whether a long can be represented without precision loss.
 *
 * @param n {Number} The number.
 *
 * Two things to note:
 *
 * + We are not using the `Number` constants for compatibility with older
 *   browsers.
 * + We divide the bounds by two to avoid rounding errors during zigzag encoding
 *   (see https://github.com/mtth/avsc/issues/455).
 */
function isSafeLong(n: number): boolean {
  return n >= -4503599627370496 && n <= 4503599627370496;
}

/**
 * Check whether an object is the JSON representation of a buffer.
 */
function isJsonBuffer(obj: any): any {
  return obj && obj.type === 'Buffer' && Array.isArray(obj.data);
}

/**
 * Throw a somewhat helpful error on invalid object.
 *
 * @param path {Array} Passed from hook, but unused (because empty where this
 * function is used, since we aren't keeping track of it for effiency).
 * @param val {...} The object to reject.
 * @param type {Type} The type to check against.
 *
 * This method is mostly used from `_write` to signal an invalid object for a
 * given type. Note that this provides less information than calling `isValid`
 * with a hook since the path is not propagated (for efficiency reasons).
 */
function throwInvalidError(val: any, type: any): never {
  throw new Error(`invalid ${j(type.schema())}: ${j(val)}`);
}

function maybeQualify(name: string, ns?: string): string {
  const unqualified = utils.unqualify(name);
  // Primitives are always in the global namespace.
  return isPrimitive(unqualified) ? unqualified : utils.qualify(name, ns);
}

/**
 * Get a type's bucket when included inside an unwrapped union.
 *
 * @param type {Type} Any type.
 */
function getTypeBucket(type: any): any {
  const typeName = type.typeName;
  switch (typeName) {
    case 'double':
    case 'float':
    case 'int':
    case 'long':
      return 'number';
    case 'bytes':
    case 'fixed':
      return 'buffer';
    case 'enum':
      return 'string';
    case 'map':
    case 'error':
    case 'record':
      return 'object';
    default:
      return typeName;
  }
}

/**
 * Infer a value's bucket (see unwrapped unions for more details).
 *
 * @param val {...} Any value.
 */
function getValueBucket(
  val: any
):
  | 'string'
  | 'number'
  | 'bigint'
  | 'boolean'
  | 'symbol'
  | 'undefined'
  | 'object'
  | 'function'
  | 'null'
  | 'array'
  | 'buffer' {
  if (val === null) {
    return 'null';
  }
  const bucket = typeof val;
  if (bucket === 'object') {
    // Could be bytes, fixed, array, map, or record.
    if (Array.isArray(val)) {
      return 'array';
    } else if (isBufferLike(val)) {
      return 'buffer';
    }
  }
  return bucket;
}

/**
 * Check whether a collection of types leads to an ambiguous union.
 *
 * @param types {Array} Array of types.
 */
function isAmbiguous(types: any): boolean {
  const buckets: Record<string, any> = {};
  for (let i = 0, l = types.length; i < l; i++) {
    const type = types[i];
    if (!RealType.isType(type, 'logical')) {
      const bucket = getTypeBucket(type);
      if (buckets[bucket]) {
        return true;
      }
      buckets[bucket] = true;
    }
  }
  return false;
}

/**
 * Combine number types.
 *
 * Note that never have to create a new type here, we are guaranteed to be able
 * to reuse one of the input types as super-type.
 */
function combineNumbers(types: any): any {
  const typeNames = ['int', 'long', 'float', 'double'];
  let superIndex = -1;
  let superType = null;
  for (let i = 0, l = types.length; i < l; i++) {
    const type = types[i];
    const index = typeNames.indexOf(type.typeName);
    if (index > superIndex) {
      superIndex = index;
      superType = type;
    }
  }
  return superType;
}

/**
 * Combine enums and strings.
 *
 * The order of the returned symbols is undefined and the returned enum is
 *
 */
function combineStrings(types: any, opts?: any): any {
  const symbols: Record<string, any> = {};
  for (let i = 0, l = types.length; i < l; i++) {
    const type = types[i];
    if (type.typeName === 'string') {
      // If at least one of the types is a string, it will be the supertype.
      return type;
    }
    const typeSymbols = type.symbols;
    for (let j = 0, m = typeSymbols.length; j < m; j++) {
      symbols[typeSymbols[j]] = true;
    }
  }
  return RealType.forSchema(
    {type: 'enum', symbols: Object.keys(symbols)},
    opts
  );
}

/**
 * Combine bytes and fixed.
 *
 * This function is optimized to avoid creating new types when possible: in
 * case of a size mismatch between fixed types, it will continue looking
 * through the array to find an existing bytes type (rather than exit early by
 * creating one eagerly).
 */
function combineBuffers(types: any, opts?: any): any {
  let size = -1;
  for (let i = 0, l = types.length; i < l; i++) {
    const type = types[i];
    if (type.typeName === 'bytes') {
      return type;
    }
    if (size === -1) {
      size = type.size;
    } else if (type.size !== size) {
      // Don't create a bytes type right away, we might be able to reuse one
      // later on in the types array. Just mark this for now.
      size = -2;
    }
  }
  return size < 0 ? RealType.forSchema('bytes', opts) : types[0];
}

/**
 * Combine maps and records.
 *
 * Field defaults are kept when possible (i.e. when no coercion to a map
 * happens), with later definitions overriding previous ones.
 */
function combineObjects(types: any, opts?: any): any {
  const allTypes = []; // Field and value types.
  const fieldTypes: Record<string, any> = {}; // Record field types grouped by field name.
  const fieldDefaults: Record<string, any> = {};
  let isValidRecord = true;

  // Check whether the final type will be a map or a record.
  for (let i = 0, l = types.length; i < l; i++) {
    const type = types[i];
    if (type.typeName === 'map') {
      isValidRecord = false;
      allTypes.push(type.valuesType);
    } else {
      const fields = type.fields;
      for (let j = 0, m = fields.length; j < m; j++) {
        const field = fields[j];
        const fieldName = field.name;
        const fieldType = field.type;
        allTypes.push(fieldType);
        if (isValidRecord) {
          if (!fieldTypes[fieldName]) {
            fieldTypes[fieldName] = [];
          }
          fieldTypes[fieldName].push(fieldType);
          const fieldDefault = field.defaultValue();
          if (fieldDefault !== undefined) {
            // Later defaults will override any previous ones.
            fieldDefaults[fieldName] = fieldDefault;
          }
        }
      }
    }
  }

  let fieldNames;
  if (isValidRecord) {
    // Check that no fields are missing and that we have the approriate
    // defaults for those which are.
    fieldNames = Object.keys(fieldTypes);
    for (let i = 0, l = fieldNames.length; i < l; i++) {
      const fieldName = fieldNames[i]!;
      if (
        fieldTypes[fieldName].length < types.length &&
        fieldDefaults[fieldName] === undefined
      ) {
        // At least one of the records is missing a field with no default.
        if (opts && opts.strictDefaults) {
          isValidRecord = false;
        } else {
          fieldTypes[fieldName].unshift(RealType.forSchema('null', opts));
          fieldDefaults[fieldName] = null;
        }
      }
    }
  }

  let schema;
  if (isValidRecord) {
    schema = {
      type: 'record',
      fields: fieldNames!.map((s) => {
        let fieldType: any = RealType.forTypes(fieldTypes[s], opts);
        const fieldDefault = fieldDefaults[s];
        if (
          fieldDefault !== undefined &&
          ~fieldType.typeName.indexOf('union')
        ) {
          // Ensure that the default's corresponding type is first.
          const unionTypes = fieldType.types.slice();
          let i = 0;
          const l = unionTypes.length;
          for (; i < l; i++) {
            if (unionTypes[i].isValid(fieldDefault)) {
              break;
            }
          }
          if (i > 0) {
            const unionType = unionTypes[0];
            unionTypes[0] = unionTypes[i];
            unionTypes[i] = unionType;
            fieldType = RealType.forSchema(unionTypes, opts);
          }
        }
        return {
          name: s,
          type: fieldType,
          default: fieldDefaults[s],
        };
      }),
    };
  } else {
    schema = {
      type: 'map',
      values: RealType.forTypes(allTypes, opts),
    };
  }
  return RealType.forSchema(schema, opts);
}

const TYPES: Record<string, new (schema: any, opts: any) => RealType> = {
  array: ArrayType,
  boolean: BooleanType,
  bytes: BytesType,
  double: DoubleType,
  enum: EnumType,
  error: RecordType,
  fixed: FixedType,
  float: FloatType,
  int: IntType,
  long: LongType,
  map: MapType,
  null: NullType,
  record: RecordType,
  string: StringType,
};

export const internals = {
  RealType,
  getTypeBucket,
  getValueBucket,
  isPrimitive,
  builtins: (function (): Record<string, any> {
    const types: Record<string, any> = {
      LogicalType,
      UnwrappedUnionType,
      WrappedUnionType,
    };
    const typeNames = Object.keys(TYPES);
    for (let i = 0, l = typeNames.length; i < l; i++) {
      const typeName = typeNames[i]!;
      types[getClassName(typeName)] = TYPES[typeName];
    }
    return types;
  })(),
};
