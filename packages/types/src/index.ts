import type {
  BuiltinType,
  CombineTypesOptions,
  CustomLongType,
  InferTypeOptions,
  LogicalType as Logical,
  LongMethods,
  ParseTypeOptions,
  Schema,
  Type,
} from './interfaces';
import {
  LogicalType as BaseLogicalType,
  LongType,
  Type as Runtime,
} from './types';
export * from './interfaces';
export {ValidationError, type ValidationIssue} from './values';
/** Compile a schema with caller-supplied output and input types. */
export function parseType<O = unknown, I = O>(
  schema: Schema<Type>,
  options?: ParseTypeOptions
): Type<O, I> {
  return Runtime.forSchema(schema, options) as Type<O, I>;
}
/** Infer an Avro schema from a runtime value. */
export function inferType<O = unknown, I = O>(
  value: unknown,
  options?: InferTypeOptions
): Type<O, I> {
  return Runtime.forValue(value, options);
}
export function combineTypes<O = unknown, I = O>(
  types: ReadonlyArray<Type>,
  options?: CombineTypesOptions
): Type<O, I> {
  return Runtime.forTypes(types, options);
}
type Matching<
  N extends string,
  T extends BuiltinType = BuiltinType,
> = T extends unknown
  ? Extract<T['typeName'], `${N}${string}`> extends never
    ? never
    : T
  : never;
export function isType(value: unknown): value is BuiltinType;
export function isType<N extends string>(
  value: unknown,
  ...prefixes: N[]
): value is Matching<N>;
export function isType(value: unknown, ...prefixes: string[]): boolean {
  return Runtime.isType(value, ...prefixes);
}
export function createLongType<V>(
  methods: LongMethods<V>,
  noUnpack = false
): CustomLongType<V> {
  return LongType.__with(methods, noUnpack) as unknown as CustomLongType<V>;
}
export function setMaxCollectionItems(limit: number): void {
  Runtime.__setMaxCollectionItems(limit);
}
const LogicalBase = BaseLogicalType as unknown as new <O, I, U, J>(
  schema: Schema<Type>,
  opts?: ParseTypeOptions
) => Logical<O, I, U, J>;
export abstract class LogicalType<
  O = unknown,
  I = O,
  U = unknown,
  J = U,
> extends LogicalBase<O, I, U, J> {
  protected abstract _toValue(value: I): J | undefined;
  protected abstract _fromValue(value: U): O;
  protected _resolve(_writer: Type): ((value: unknown) => O) | undefined {
    return undefined;
  }
  protected _export(_schema: Record<string, unknown>): void {}
}
