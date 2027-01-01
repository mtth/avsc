import type {
  Field,
  JsonEncodeOptions,
  Type,
  ValidationOptions,
} from './interfaces';

export interface ValidationIssue {
  readonly path: ReadonlyArray<string>;
  readonly value: unknown;
  readonly expectedType: Type;
}

export class ValidationError extends Error {
  readonly code = 'ERR_AVRO_INCOMPATIBLE_VALUE';
  constructor(
    readonly type: Type,
    readonly errors: ReadonlyArray<ValidationIssue>
  ) {
    super(
      errors
        .map(
          ({path, expectedType}) =>
            `$${path.map((k) => '.' + k).join('')} expected ${expectedType.typeName}`
        )
        .join('\n')
    );
  }
}

export function checkValid(
  type: Type,
  value: unknown,
  opts?: ValidationOptions
): void {
  if (type.isValid(value, {noUndeclaredFields: opts?.noUndeclaredFields})) {
    return;
  }
  const errors: ValidationIssue[] = [];
  type.isValid(value, {
    ...opts,
    errorHook(path, item, expectedType, root) {
      errors.push({path, value: item, expectedType});
      opts?.errorHook?.(path, item, expectedType, root);
    },
  });
  throw new ValidationError(type, errors);
}

export const enum Conversion {
  Native,
  Buffer,
  FromJSON,
  ToJSON,
}

export const enum Wrapping {
  Native,
  Promote,
  ReadDefault,
  WriteDefault,
}

export interface CopyOptions extends JsonEncodeOptions {
  readonly coerce?: Conversion;
  readonly wrap?: Wrapping;
  readonly qualifyNames?: boolean;
  readonly skip?: boolean;
  readonly fieldHook?: (field: Field, value: unknown, record: Type) => unknown;
}

interface Convertible {
  _copy(value: unknown, options: CopyOptions): unknown;
}

export function fromDefault(type: Convertible, value: unknown): unknown {
  return type._copy(value, {
    coerce: Conversion.FromJSON,
    wrap: Wrapping.ReadDefault,
  });
}

export function toDefault(type: Convertible, value: unknown): unknown {
  return type._copy(value, {
    coerce: Conversion.ToJSON,
    wrap: Wrapping.WriteDefault,
  });
}

export function fromJSON(type: Convertible, value: unknown): unknown {
  return type._copy(value, {coerce: Conversion.FromJSON});
}

export function toJSON(
  type: Convertible,
  value: unknown,
  opts?: JsonEncodeOptions
): unknown {
  return type._copy(value, {
    coerce: Conversion.ToJSON,
    omitDefaultValues: opts?.omitDefaultValues,
  });
}

function equalJSON(a: unknown, b: unknown): boolean {
  if (a === b) {
    return true;
  }
  if (
    !a ||
    !b ||
    typeof a !== 'object' ||
    typeof b !== 'object' ||
    Array.isArray(a) !== Array.isArray(b)
  ) {
    return false;
  }
  const keys = Object.keys(a);
  return (
    keys.length === Object.keys(b).length &&
    keys.every(
      (key) =>
        Object.prototype.hasOwnProperty.call(b, key) &&
        equalJSON(Reflect.get(a, key), Reflect.get(b, key))
    )
  );
}

export function recordJSON(
  fields: ReadonlyArray<Field>,
  values: ReadonlyArray<unknown>,
  opts: JsonEncodeOptions
): Record<string, unknown> {
  const entries: [string, unknown][] = [];
  fields.forEach((field, i) => {
    const value = values[i];
    if (opts.omitDefaultValues) {
      const fallback = field.defaultValue();
      if (
        fallback !== undefined &&
        equalJSON(value, field.type.jsonEncode(fallback, opts))
      ) {
        return;
      }
    }
    entries.push([field.name, value]);
  });
  return Object.fromEntries(entries);
}
