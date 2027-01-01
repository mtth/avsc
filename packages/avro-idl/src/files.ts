import * as fs from 'node:fs';
import * as path from 'node:path';

export type ImportHook = (
  request: {path: string; importerPath: string; kind: string},
  callback: (
    error?: Error | null,
    payload?: {contents: string; path: string}
  ) => void
) => void;

/** Default (asynchronous) file loading function for assembling IDLs. */
export function createImportHook(): ImportHook {
  const imports = new Set<string>();
  return function ({path: fpath, importerPath}, cb) {
    fpath = path.resolve(path.dirname(importerPath), fpath);
    if (imports.has(fpath)) {
      // Already imported, return nothing to avoid duplicating attributes.
      process.nextTick(cb);
      return;
    }
    imports.add(fpath);
    fs.readFile(fpath, {encoding: 'utf8'}, (err, data) => {
      if (err) {
        return cb(err);
      }
      return cb(null, {contents: data, path: fpath});
    });
  };
}

/**
 * Synchronous file loading function for assembling IDLs.
 *
 * This is only for internal use (inside `read`). The returned
 * hook should only be called on paths that are guaranteed to exist (where
 * `fs.readFileSync` will not throw, otherwise the calling `assemble` call will
 * throw rather than return the error to the callback).
 */
export function createSyncImportHook(): ImportHook {
  const imports = new Set<string>();
  return function ({path: fpath, importerPath}, cb) {
    fpath = path.resolve(path.dirname(importerPath), fpath);
    if (imports.has(fpath)) {
      cb();
    } else {
      imports.add(fpath);
      cb(null, {
        contents: fs.readFileSync(fpath, {encoding: 'utf8'}),
        path: fpath,
      });
    }
  };
}

/**
 * Check if the given input string is "path-like" or a path to an existing file,
 * and if so, read it. This requires it to contain a path separator
 * (`path.sep`). If not, this will return `null`.
 */
export function tryReadFileSync(str: string): string | null {
  if (typeof str == 'string' && str.indexOf(path.sep) !== -1) {
    try {
      // Try interpreting `str` as path to a file.
      return fs.readFileSync(str, {encoding: 'utf8'});
    } catch (err) {
      // If the file doesn't exist, return `null`. Rethrow all other errors.
      if (!(err instanceof Error && 'code' in err && err.code === 'ENOENT')) {
        throw err;
      }
    }
  }
  return null;
}
