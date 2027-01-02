export type PrimitiveTypeName =
  'int' | 'long' | 'float' | 'double' | 'string' | 'boolean' | 'bytes' | 'null';

export interface SchemaAttributes {
  readonly logicalType?: string;
  readonly doc?: string;
  readonly [attribute: string]: unknown;
}

export interface NamedSchemaAttributes extends SchemaAttributes {
  readonly name?: string;
  readonly namespace?: string;
  readonly aliases?: ReadonlyArray<string>;
}

export interface PrimitiveSchema extends SchemaAttributes {
  readonly type: PrimitiveTypeName;
}

export interface ArraySchema<T = never> extends SchemaAttributes {
  readonly type: 'array';
  readonly items: Schema<T>;
}

export interface MapSchema<T = never> extends SchemaAttributes {
  readonly type: 'map';
  readonly values: Schema<T>;
}

export interface EnumSchema extends NamedSchemaAttributes {
  readonly type: 'enum';
  readonly symbols: ReadonlyArray<string>;
  readonly default?: string;
}

export interface FixedSchema extends NamedSchemaAttributes {
  readonly type: 'fixed';
  readonly size: number;
}

export interface FieldSchema<T = never> {
  readonly name: string;
  readonly type: Schema<T>;
  readonly doc?: string;
  readonly aliases?: ReadonlyArray<string>;
  readonly default?: unknown;
  readonly order?: 'ascending' | 'descending' | 'ignore';
}

export interface RecordSchema<T = never> extends NamedSchemaAttributes {
  readonly type: 'record' | 'error';
  readonly fields: ReadonlyArray<FieldSchema<T>>;
}

export type Schema<T = never> =
  | string
  | PrimitiveSchema
  | ArraySchema<T>
  | MapSchema<T>
  | RecordSchema<T>
  | FixedSchema
  | EnumSchema
  | ReadonlyArray<Schema<T>>
  | T;

export interface Scope {
  readonly namespace?: string;
  readonly path: ReadonlyArray<string>;
}

export interface ParseTypeOptions {
  readonly namespace?: string;
  readonly registry?: Record<string, Type>;
  readonly noAnonymousTypes?: boolean;
  readonly assertLogicalTypes?: boolean;
  readonly errorStackTraces?: boolean;
  readonly logicalTypes?: Readonly<
    Record<
      string,
      new (schema: Schema<Type>, opts: ParseTypeOptions) => LogicalType
    >
  >;
  readonly typeHook?: (
    schema: Schema<Type>,
    opts: ParseTypeOptions,
    scope: Scope
  ) => Type | undefined;
  readonly wrapUnions?:
    | boolean
    | 'auto'
    | 'never'
    | 'always'
    | ((
        types: ReadonlyArray<Type>
      ) => ((value: unknown) => number) | undefined);
}

export interface CombineTypesOptions extends ParseTypeOptions {
  readonly strictDefaults?: boolean;
}

export interface InferTypeOptions extends CombineTypesOptions {
  readonly emptyArrayType?: Type;
  readonly valueHook?: (
    value: unknown,
    opts: InferTypeOptions
  ) => Type | undefined;
}

export interface ValidationOptions {
  readonly noUndeclaredFields?: boolean;
  readonly errorHook?: (
    path: ReadonlyArray<string>,
    value: unknown,
    type: Type,
    root: unknown
  ) => void;
}

export interface SchemaOptions {
  readonly exportAttrs?: boolean;
  readonly noDeref?: boolean;
}

export interface JsonEncodeOptions {
  readonly omitDefaultValues?: boolean;
}

export interface Resolver<O = unknown, I = O, W = unknown> {
  readonly _readerType: Type<O, I>;
  readonly _writerType: Type<W, unknown>;
}

export interface Type<O = unknown, I = O> {
  readonly name: string | undefined;
  readonly doc: string | undefined;
  readonly aliases: ReadonlyArray<string> | undefined;
  readonly typeName: string;
  readonly branchName: string | undefined;
  binaryEncode(value: I): Uint8Array;
  binaryDecode(
    buf: Uint8Array,
    resolver?: Resolver<O, I>,
    noCheck?: boolean
  ): O;
  binaryEncodeAt(value: I, buf: Uint8Array, pos?: number): number;
  /** Return the offset after one value, or -1 for incomplete input. */
  binarySkipAt(buf: Uint8Array, pos?: number): number;
  binaryDecodeAt(
    buf: Uint8Array,
    pos?: number,
    resolver?: Resolver<O, I>
  ): {value: O; offset: number} | {value: undefined; offset: -1};
  binaryCompare(a: Uint8Array, b: Uint8Array): number;
  jsonEncode(value: I, opts?: JsonEncodeOptions): unknown;
  jsonDecode(data: unknown, resolver?: Resolver<O, I>): O;
  createResolver<W, J>(
    writer: Type<W, J>,
    opts?: {ignoreNamespaces?: boolean}
  ): Resolver<O, I, W>;
  isValid(value: unknown, opts?: ValidationOptions): value is I;
  checkValid(value: unknown, opts?: ValidationOptions): asserts value is I;
  clone(value: I): O;
  compare(a: I, b: I): number;
  wrap(value: I): unknown;
  random(): O;
  equals(other: Type, opts?: {strict?: boolean}): boolean;
  fingerprint(algorithm?: string): Uint8Array;
  schema(opts?: SchemaOptions): Schema;
  toJSON(): Schema;
  inspect(): string;
}

export interface PrimitiveType<V, N extends PrimitiveTypeName> extends Type<V> {
  readonly typeName: N;
}

export type NullType = PrimitiveType<null, 'null'>;

export type BooleanType = PrimitiveType<boolean, 'boolean'>;

export type StringType = PrimitiveType<string, 'string'>;

export type IntType = PrimitiveType<number, 'int'>;

export type LongType = PrimitiveType<number, 'long'>;

export type FloatType = PrimitiveType<number, 'float'>;

export type DoubleType = PrimitiveType<number, 'double'>;

export type BytesType = PrimitiveType<Uint8Array, 'bytes'>;

export interface FixedType extends Type<Uint8Array> {
  readonly typeName: 'fixed';
  readonly size: number;
}

export interface EnumType<V extends string = string> extends Type<V> {
  readonly typeName: 'enum';
  readonly symbols: ReadonlyArray<V>;
}

export interface ArrayType<O = unknown, I = O> extends Type<
  O[],
  ReadonlyArray<I>
> {
  readonly typeName: 'array';
  readonly itemsType: Type<O, I>;
}

export interface MapType<O = unknown, I = O> extends Type<
  Record<string, O>,
  Record<string, I>
> {
  readonly typeName: 'map';
  readonly valuesType: Type<O, I>;
}

export interface Field<O = unknown, I = O> {
  readonly name: string;
  readonly aliases: ReadonlyArray<string>;
  readonly order: string;
  readonly type: Type<O, I>;
  defaultValue(): O | undefined;
}

interface RecordFields<O, I> extends Type<O, I> {
  readonly fields: ReadonlyArray<Field>;
  field(name: string): Field | undefined;
}

export type RecordType<O = unknown, I = O> = RecordFields<O, I> &
  (
    | {readonly typeName: 'record'}
    | {
        readonly typeName: 'error';
        readonly recordConstructor: new (...args: unknown[]) => O;
      }
  );

export interface UnionType<O = unknown, I = O> extends Type<O, I> {
  readonly typeName: 'union:wrapped' | 'union:unwrapped';
  readonly types: ReadonlyArray<Type>;
}

export interface LogicalType<
  O = unknown,
  I = O,
  U = unknown,
  J = U,
> extends Type<O, I> {
  readonly typeName: `logical:${string}`;
  readonly underlyingType: Type<U, J>;
}

export interface CustomLongType<V = unknown> extends Type<V> {
  readonly typeName: 'abstract:long';
}

export interface LongMethods<V> {
  toBuffer(value: V): Uint8Array;
  fromBuffer(buf: Uint8Array): V;
  toJSON(value: V): unknown;
  fromJSON(data: unknown): V;
  isValid(value: unknown): boolean;
  compare(a: V, b: V): number;
}

export type SomeType =
  | NullType
  | BooleanType
  | StringType
  | IntType
  | LongType
  | FloatType
  | DoubleType
  | BytesType
  | FixedType
  | EnumType
  | ArrayType
  | MapType
  | RecordType
  | UnionType
  | CustomLongType
  | LogicalType;
