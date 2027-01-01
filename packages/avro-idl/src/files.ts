import * as fs from 'node:fs';
import * as path from 'node:path';

export type ImportHook = (
  request: {
    readonly path: string;
    readonly importerPath: string;
    readonly kind: string;
  },
  callback: (
    error?: Error | null,
    payload?: {readonly contents: string; readonly path: string}
  ) => void
) => void;

export function createImportHook(): ImportHook {
  const imports = new Set<string>();
  return function ({path: fpath, importerPath}, cb) {
    fpath = path.resolve(path.dirname(importerPath), fpath);
    if (imports.has(fpath)) {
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

// Synchronous reads propagate file errors directly.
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

// Require a path separator to avoid treating type names as files.
export function tryReadFileSync(str: string): string | null {
  if (typeof str == 'string' && str.indexOf(path.sep) !== -1) {
    try {
      return fs.readFileSync(str, {encoding: 'utf8'});
    } catch (err) {
      if (!(err instanceof Error && 'code' in err && err.code === 'ENOENT')) {
        throw err;
      }
    }
  }
  return null;
}
