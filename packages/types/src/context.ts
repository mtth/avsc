import type {ParseTypeOptions, Scope, Type} from './interfaces';

export const logical = Symbol('logical');

interface Context extends ParseTypeOptions, Scope {
  readonly registry: Record<string, Type>;
  readonly [logical]?: Type;
}

export function context(opts?: Partial<Context>): Context {
  return {...opts, registry: opts?.registry ?? {}, path: opts?.path ?? []};
}

export function child(opts: Context, step: string): Context {
  return {...opts, path: [...(opts?.path ?? []), step]};
}
