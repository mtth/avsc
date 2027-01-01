interface Token<T> {
  readonly pos: number;
  readonly id: string;
  readonly val: T;
}

interface TokenValues {
  readonly '(eof)': undefined;
  readonly javadoc: string;
  readonly json: unknown;
  readonly name: string;
  readonly number: string;
  readonly operator: string;
  readonly string: string;
}

type TokenId = keyof TokenValues;

type DefaultTokenId = Exclude<TokenId, 'json'>;

interface TokenOptions<I extends TokenId = TokenId> {
  readonly id?: I;
  readonly val?: string;
  readonly emitJavadoc?: boolean;
  readonly silent?: boolean;
}

export class Tokenizer {
  private readonly _str: string;
  pos: number;

  constructor(str: string) {
    this._str = str;
    this.pos = 0;
  }

  next<I extends TokenId = DefaultTokenId>(
    opts?: TokenOptions<I> & {readonly silent?: false}
  ): Token<TokenValues[I]>;
  next<I extends TokenId = DefaultTokenId>(
    opts: TokenOptions<I>
  ): Token<TokenValues[I]> | undefined;
  next(opts: TokenOptions = {}): Token<unknown> | undefined {
    const token = {pos: this.pos, id: '(eof)', val: undefined as unknown};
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
          try {
            token.val = JSON.parse(raw);
          } catch {
            throw this.error('invalid JSON', token);
          }
        } else if (token.id === 'name') {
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
      this.pos = token.pos;
      return undefined;
    }
    throw err;
  }

  error(reason: string, context: Token<unknown> | number): Error {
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

  private _endOf(pat: RegExp): number {
    let pos = this.pos;
    const str = this._str;
    while (pat.test(str.charAt(pos))) {
      pos++;
    }
    return pos;
  }

  private _endOfString(): number {
    let pos = this.pos + 1;
    const str = this._str;
    let c;
    while ((c = str.charAt(pos))) {
      if (c === '"') {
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

  private _endOfJson(): number {
    // Find the token boundary and leave validation to JSON.parse.
    const str = this._str;
    let pos = this.pos;
    let c = str.charAt(pos++);
    if (/[\d-]/.test(c)) {
      while (/[eE\d.+-]/.test(str.charAt(pos))) {
        pos++;
      }
      return pos;
    } else if (
      str.startsWith('true', this.pos) ||
      str.startsWith('null', this.pos)
    ) {
      return pos + 3;
    } else if (str.startsWith('false', this.pos)) {
      return pos + 4;
    }

    let depth = 0;
    let literal = false;
    do {
      switch (c) {
        case '{':
        case '[':
          if (!literal) {
            depth++;
          }
          break;
        case '}':
        case ']':
          if (!literal && !--depth) {
            return pos;
          }
          break;
        case '"':
          literal = !literal;
          if (!depth && !literal) {
            return pos;
          }
          break;
        case '\\':
          pos++;
      }
    } while ((c = str.charAt(pos++)));

    throw this.error('invalid JSON', this.pos);
  }
}

function extractJavadoc(str: string): string {
  const lines = str
    .replace(/^[ \t]+|[ \t]+$/g, '')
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
