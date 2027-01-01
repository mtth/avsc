import {jsonEnd} from './utils';

interface Token<T> {
  pos: number;
  id: string;
  val: T;
}

interface TokenOptions {
  id?: string;
  val?: string;
  emitJavadoc?: boolean;
  silent?: boolean;
}

/**
 * Simple class to split an input string into tokens.
 *
 * There are different types of tokens, characterized by their `id`:
 *
 * + `number` numbers.
 * + `name` references.
 * + `string` double-quoted.
 * + `operator`, anything else, always single character.
 * + `javadoc`, only emitted when `next` is called with `emitJavadoc` set.
 * + `json`, only emitted when `next` is called with `'json'` as `id` (the
 *   tokenizer doesn't have enough context to predict these).
 */
export class Tokenizer {
  private readonly _str: string;
  pos: number;

  constructor(str: string) {
    this._str = str;
    this.pos = 0;
  }

  next(opts: TokenOptions & {id: 'json'; silent?: false}): Token<unknown>;
  next(
    opts: TokenOptions & {id: 'name' | 'number' | 'string'; silent?: false}
  ): Token<string>;
  next(
    opts?: TokenOptions & {id?: undefined; silent?: false}
  ): Token<string | undefined>;
  next(opts: TokenOptions & {id: 'javadoc'}): Token<string> | undefined;
  next(opts: TokenOptions): Token<unknown> | undefined;
  next(opts: TokenOptions = {}): Token<unknown> | undefined {
    const token: Token<unknown> = {pos: this.pos, id: '(eof)', val: undefined};
    const javadoc = this._skip(opts.emitJavadoc);
    if (typeof javadoc == 'string') {
      token.id = 'javadoc';
      token.val = javadoc;
    } else {
      const pos = this.pos;
      const str = this._str;
      const c = str.charAt(pos);
      if (c) {
        if (opts.id === 'json') {
          token.id = 'json';
          this.pos = this._endOfJson();
        } else if (c === '"') {
          token.id = 'string';
          this.pos = this._endOfString();
        } else if (/[0-9]/.test(c)) {
          token.id = 'number';
          this.pos = this._endOf(/[0-9]/);
        } else if (/[`A-Za-z_.]/.test(c)) {
          token.id = 'name';
          this.pos = this._endOf(/[`A-Za-z0-9_.]/);
        } else {
          token.id = 'operator';
          this.pos = pos + 1;
        }
        const raw = str.slice(pos, this.pos);
        token.val = raw;
        if (token.id === 'json') {
          // Let's be nice and give a more helpful error message when this
          // occurs (JSON parsing errors wouldn't let us find the location
          // otherwise).
          try {
            token.val = JSON.parse(raw);
          } catch {
            throw this.error('invalid JSON', token);
          }
        } else if (token.id === 'name') {
          // Unescape names (our parser doesn't need them).
          token.val = raw.replace(/`/g, '');
        }
      }
    }

    let err;
    if (opts.id && opts.id !== token.id) {
      err = this.error(`expected ID ${opts.id}`, token);
    } else if (opts.val && opts.val !== token.val) {
      err = this.error(`expected value ${opts.val}`, token);
    }
    if (!err) {
      return token;
    } else if (opts.silent) {
      this.pos = token.pos; // Backtrack to start of token.
      return undefined;
    }
    throw err;
  }

  error(reason: string, context: Token<unknown> | number): Error {
    // Context must be either a token or a position.
    const isToken = typeof context !== 'number';
    const pos = isToken ? context.pos : context;
    const str = this._str;
    let lineNum = 1;
    let lineStart = 0;
    for (let i = 0; i < pos; i++) {
      if (str.charAt(i) === '\n') {
        lineNum++;
        lineStart = i;
      }
    }
    const msg = isToken
      ? `invalid token ${JSON.stringify(context)}: ${reason}`
      : reason;
    return Object.assign(new Error(msg), {
      token: isToken ? context : undefined,
      lineNum,
      colNum: pos - lineStart,
    });
  }

  /** Skip whitespace and comments. */
  private _skip(emitJavadoc?: boolean): string | undefined {
    const str = this._str;
    let isJavadoc = false;
    let c;

    while ((c = str.charAt(this.pos)) && /\s/.test(c)) {
      this.pos++;
    }
    const pos = this.pos;
    if (c === '/') {
      switch (str.charAt(this.pos + 1)) {
        case '/':
          this.pos += 2;
          while ((c = str.charAt(this.pos)) && c !== '\n') {
            this.pos++;
          }
          return this._skip(emitJavadoc);
        case '*':
          this.pos += 2;
          if (str.charAt(this.pos) === '*') {
            isJavadoc = true;
          }
          while ((c = str.charAt(this.pos++))) {
            if (c === '*' && str.charAt(this.pos) === '/') {
              this.pos++;
              if (isJavadoc && emitJavadoc) {
                return extractJavadoc(str.slice(pos + 3, this.pos - 2));
              }
              return this._skip(emitJavadoc);
            }
          }
          throw this.error('unterminated comment', pos);
      }
    }
    return undefined;
  }

  /** Generic end of method. */
  private _endOf(pat: RegExp): number {
    let pos = this.pos;
    const str = this._str;
    while (pat.test(str.charAt(pos))) {
      pos++;
    }
    return pos;
  }

  /** Find end of a string. */
  private _endOfString(): number {
    let pos = this.pos + 1; // Skip first double quote.
    const str = this._str;
    let c;
    while ((c = str.charAt(pos))) {
      if (c === '"') {
        // The spec doesn't explicitly say so, but IDLs likely only
        // allow double quotes for strings (C- and Java-style).
        return pos + 1;
      }
      if (c === '\\') {
        pos += 2;
      } else {
        pos++;
      }
    }
    throw this.error('unterminated string', pos - 1);
  }

  /** Find end of JSON object, throwing an error if the end is reached first. */
  private _endOfJson(): number {
    const pos = jsonEnd(this._str, this.pos);
    if (pos < 0) {
      throw this.error('invalid JSON', pos);
    }
    return pos;
  }
}

/**
 * Extract Javadoc contents from the comment.
 *
 * The parsing done is very simple and simply removes the line prefixes and
 * leading / trailing empty lines. It's better to be conservative with
 * formatting rather than risk losing information.
 */
function extractJavadoc(str: string): string {
  const lines = str
    .replace(/^[ \t]+|[ \t]+$/g, '') // Trim whitespace.
    .split('\n')
    .map((line, i) => {
      return i ? line.replace(/^\s*\*\s?/, '') : line;
    });
  while (lines.length && !lines[0]) {
    lines.shift();
  }
  while (lines.length && !lines[lines.length - 1]) {
    lines.pop();
  }
  return lines.join('\n');
}
