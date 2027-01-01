import {randomFillSync} from 'node:crypto';
import {Duplex, Transform, type TransformCallback} from 'node:stream';

import {isType, parseType, type Schema, type Type} from '#types';

import {
  type Header,
  HEADER_TYPE,
  LONG_TYPE,
  MAGIC_BYTES,
  MAP_BYTES_TYPE,
} from './containers';
import {OrderedQueue} from './queue';

type Callback = (error?: Error | null) => void;
type CodecCallback = (error: Error | null, data?: Uint8Array) => void;
export type Codec = (buffer: Uint8Array, callback: CodecCallback) => void;
export type Codecs = Record<string, Codec>;

export interface RawDecoderOptions {
  noDecode?: boolean;
  /** @deprecated Use noDecode instead. This option is ignored. */
  decode?: boolean;
}

export interface RawEncoderOptions {
  batchSize?: number;
}

export interface BlockDecoderOptions {
  noDecode?: boolean;
  readerSchema?: Schema<Type>;
  codecs?: Codecs;
  parseHook?: (schema: Schema) => Schema<Type>;
}

export interface BlockEncoderOptions {
  blockSize?: number;
  codec?: string;
  codecs?: Codecs;
  metadata?: Record<string, Uint8Array>;
  writeHeader?: boolean | 'always' | 'never' | 'auto';
  /** @deprecated Use writeHeader instead. */
  omitHeader?: boolean;
  syncMarker?: Uint8Array;
}

type Reader = (
  buffer: Uint8Array,
  position: number
) => {offset: number; value: unknown};

const DECODER = new TextDecoder();
const ENCODER = new TextEncoder();

// Records can occupy zero bytes, so block size alone cannot bound the count.
let maxBlockCount = 10000000;

/** Duplex stream for decoding fragments. */
export class RawDecoder extends Duplex {
  private readonly _type: Type;
  private _writeCb: Callback | null = null;
  private readonly _readValue: Reader;
  private _buf = new Uint8Array(0);
  private _pos = 0;
  private _needPush = false;
  private _finished = false;

  constructor(schema: Schema<Type>, opts?: RawDecoderOptions | null) {
    opts ??= {};
    const noDecode = !!opts.noDecode;
    super({
      readableObjectMode: !noDecode,
      allowHalfOpen: false,
    });

    this._type = parseType(schema);
    this._readValue = createReader(this._type, noDecode);

    this.on('finish', () => {
      this._finished = true;
      this._read();
    });
  }

  override _write(
    chunk: Uint8Array,
    _encoding: BufferEncoding,
    cb: Callback
  ): void {
    // Store the write callback and call it when we are done decoding all
    // records in this chunk. If we call it right away, we risk loading the
    // entire input in memory. We only need to store the latest callback since
    // the stream API guarantees that `_write` won't be called again until we
    // call the previous.
    this._writeCb = cb;

    this._buf = append(this._buf, this._pos, chunk);
    this._pos = 0;
    if (this._needPush) {
      this._read();
    }
  }

  override _read(): void {
    this._needPush = false;

    let result;
    try {
      result = this._readValue(this._buf, this._pos);
    } catch (err) {
      if (this._writeCb) {
        this._writeCb(err as Error);
      } else {
        this.emit('error', err);
      }
      return;
    }
    if (result.offset >= 0) {
      this._pos = result.offset;
      this.push(result.value);
    } else if (!this._finished) {
      this._needPush = true;
      if (this._writeCb) {
        // This should only ever be false on the first read, and only if it
        // happens before the first write.
        this._writeCb();
      }
    } else {
      this.push(null);
    }
  }
}

interface DecoderState {
  codec: string;
  decompress: Codec;
  sync: Uint8Array;
  readValue: Reader;
}

/** Duplex stream for decoding object container files. */
export class BlockDecoder extends Duplex {
  private _state?: DecoderState;
  private readonly _rType?: Type;
  private readonly _codecs?: Codecs;
  private readonly _parseHook?: BlockDecoderOptions['parseHook'];
  private _block: Uint8Array;
  private _chunkCb: Callback | null = null;
  private _buf = new Uint8Array(0);
  private _pos = 0;
  private readonly _maxBlockCount = maxBlockCount;
  private _blockPos = 0;
  private readonly _noDecode: boolean;
  private readonly _queue = new OrderedQueue<BlockData>();
  private _index = 0;
  private _remaining = 0;
  private _needPush = false;
  private _finished = false;

  constructor(opts?: BlockDecoderOptions | null) {
    opts ??= {};
    const noDecode = !!opts.noDecode;
    super({
      allowHalfOpen: true, // For async decompressors.
      readableObjectMode: !noDecode,
    });

    this._rType =
      opts.readerSchema !== undefined
        ? parseType(opts.readerSchema)
        : undefined;
    this._codecs = opts.codecs;
    this._parseHook = opts.parseHook;
    this._block = new Uint8Array(0);
    this._noDecode = noDecode;

    this.on('finish', () => {
      this._finished = true;
      if (this._needPush) {
        this._read();
      }
    });
  }

  static defaultCodecs(): Codecs {
    return {
      null(buf, cb) {
        cb(null, buf);
      },
    };
  }

  static getDefaultCodecs(): Codecs {
    return BlockDecoder.defaultCodecs();
  }

  private _decodeHeader():
    {header: Header; writer: Type; state: DecoderState} | undefined {
    const buf = this._buf;
    if (buf.length < MAGIC_BYTES.length) {
      return undefined;
    }
    if (Buffer.compare(MAGIC_BYTES, buf.subarray(0, MAGIC_BYTES.length))) {
      throw new Error('invalid magic bytes');
    }

    const {value: header, offset} = HEADER_TYPE.binaryDecodeAt(buf);
    if (!header) {
      return undefined;
    }
    this._pos = offset;

    const codec = DECODER.decode(header.meta['avro.codec']) || 'null';
    const codecs = this._codecs || BlockDecoder.getDefaultCodecs();
    const decompress = codecs[codec];
    if (!decompress) {
      throw new Error(`unknown codec: ${codec}`);
    }

    const schema: Schema = JSON.parse(
      DECODER.decode(header.meta['avro.schema'])
    );
    const writer = parseType(
      this._parseHook ? this._parseHook(schema) : schema
    );
    const readValue = createReader(writer, this._noDecode, this._rType);
    return {
      header,
      writer,
      state: {codec, decompress, sync: header.sync, readValue},
    };
  }

  override _write(
    chunk: Uint8Array,
    _encoding: BufferEncoding,
    cb: Callback
  ): void {
    this._buf = append(this._buf, this._pos, chunk);
    this._pos = 0;
    if (!this._state) {
      let decoded;
      try {
        decoded = this._decodeHeader();
      } catch (err) {
        cb(err as Error);
        return;
      }
      if (!decoded) {
        process.nextTick(cb);
        return;
      }
      this._state = decoded.state;
      this.emit(
        'metadata',
        decoded.writer,
        decoded.state.codec,
        decoded.header
      );
    }
    // The chunk completing the header can also contain complete blocks.
    this._writeChunk(this._state, cb);
  }

  override _final(cb: Callback): void {
    cb(this._state ? null : new Error('invalid header'));
  }

  override _destroy(err: Error | null, cb: (err: Error | null) => void): void {
    // Queued blocks and late codec callbacks can no longer finish this write.
    if (this._chunkCb) {
      this._chunkCb(err || new Error('decoder destroyed'));
    }
    cb(err);
  }

  private _writeChunk(
    {sync, decompress, codec}: DecoderState,
    cb: Callback
  ): void {
    let nBlocks = 1;
    const chunkCb: Callback = (err) => {
      if (err || !--nBlocks) {
        this._chunkCb = null;
        cb(err);
      }
    };
    this._chunkCb = chunkCb;
    const buf = this._buf;
    while (this._pos < buf.length) {
      let count, data;
      try {
        const itemCount = LONG_TYPE.binaryDecodeAt(buf, this._pos);
        if (itemCount.value === undefined) {
          break;
        }
        count = itemCount.value;
        if (!(count >= 0 && count <= this._maxBlockCount)) {
          throw new Error('invalid block count');
        }
        const {value: length, offset} = LONG_TYPE.binaryDecodeAt(
          buf,
          itemCount.offset
        );
        if (length === undefined) {
          break;
        }
        if (length < 0) {
          throw new Error('invalid block length');
        }
        const end = offset + length;
        const next = end + sync.length;
        if (next > buf.length) {
          break;
        }
        if (Buffer.compare(sync, buf.subarray(end, next))) {
          throw new Error('invalid sync marker');
        }
        data = buf.slice(offset, end);
        this._pos = next;
      } catch (err) {
        chunkCb(
          count === undefined
            ? new Error('invalid block count', {cause: err})
            : (err as Error)
        );
        return;
      }
      nBlocks++;
      decompress.call(
        this,
        data,
        this._createBlockCallback(codec, data.length, count, chunkCb)
      );
      if (!this._chunkCb) {
        return; // Synchronous decompression triggered a read error.
      }
    }
    chunkCb();
  }

  private _createBlockCallback(
    codec: string,
    size: number,
    count: number,
    cb: Callback
  ): CodecCallback {
    const index = this._index++;

    return (cause, data) => {
      if (this.destroyed) {
        return;
      }
      if (cause || !data) {
        const err = new Error(`${codec} codec decompression error`);
        err.cause = cause;
        this.emit('error', err);
        cb();
      } else {
        this.emit('block', new BlockInfo(count, data.length, size));
        this._queue.push(new BlockData(index, data, cb, count));
        if (this._needPush) {
          this._read();
        }
      }
    };
  }

  override _read(): void {
    if (!this._state) {
      this._needPush = true;
      return;
    }
    this._needPush = false;
    while (!this._remaining) {
      const data = this._queue.pop();
      if (!data) {
        if (this._finished) {
          this.push(null);
        } else {
          this._needPush = true;
        }
        return; // Wait for more data.
      }
      // Let the next chunk decompress while we decode this block. This can
      // start the next write synchronously, so _chunkCb may already refer
      // to that write if decoding this block fails.
      data.cb();
      this._remaining = data.count;
      this._block = data.buf;
      this._blockPos = 0;
    }

    this._remaining--;
    let result;
    try {
      result = this._state.readValue(this._block, this._blockPos);
      if (result.offset < 0) {
        throw new Error('truncated block');
      }
      this._blockPos = result.offset;
    } catch (err) {
      this._remaining = 0;
      if (this._chunkCb) {
        this._chunkCb(err as Error);
      } else {
        this.destroy(err as Error);
      }
      return;
    }
    this.push(result.value);
  }
}

/** Duplex stream for encoding. */
export class RawEncoder extends Transform {
  private readonly _type: Type;
  private _buf: Uint8Array;
  private _pos = 0;

  constructor(schema: Schema<Type>, opts?: RawEncoderOptions | null) {
    opts ??= {};
    super({
      writableObjectMode: true,
      allowHalfOpen: false,
    });

    this._type = parseType(schema);
    this._buf = new Uint8Array(opts.batchSize || 65536);

    this.on('typeError', (err: Error) => {
      this.emit('error', err);
    });
  }

  override _transform(
    val: unknown,
    _encoding: BufferEncoding,
    cb: TransformCallback
  ): void {
    let offset = encodeValue(this, this._type, this._buf, this._pos, val);
    if (offset !== undefined && offset < 0) {
      // Only the bytes before this value belong to the completed batch.
      if (this._pos) {
        this.push(this._buf.slice(0, this._pos));
      }
      const len = this._buf.length - this._pos - offset;
      if (len > this._buf.length) {
        this._buf = new Uint8Array(2 * len);
      }
      this._pos = 0;
      offset = encodeValue(this, this._type, this._buf, this._pos, val);
    }
    if (offset !== undefined) {
      this._pos = offset;
    }
    cb();
  }

  override _flush(cb: TransformCallback): void {
    if (this._pos) {
      this.push(this._buf.subarray(0, this._pos));
    }
    cb();
  }
}

/** Duplex stream to write object container files. */
export class BlockEncoder extends Duplex {
  private readonly _type: Type;
  private readonly _schema?: Schema<Type>;
  private readonly _codec: string;
  private readonly _syncMarker: Uint8Array;
  private readonly _compress: Codec;
  private readonly _metadata: Record<string, Uint8Array>;
  private _buf: Uint8Array;
  private _pos = 0;
  private readonly _maxBlockCount = maxBlockCount;
  private _blockCount = 0;
  private readonly _queue = new OrderedQueue<BlockData>();
  private _index = 0;
  private _pending = 0;
  private _finished = false;
  private _needHeader = false;
  private _needPush = false;

  constructor(schema: Schema<Type>, opts?: BlockEncoderOptions | null) {
    opts ??= {};
    super({
      allowHalfOpen: true, // To support async compressors.
      writableObjectMode: true,
    });

    if (isType(schema)) {
      this._type = schema;
    } else {
      // Keep full schema to be able to write it to the header later.
      this._schema = schema;
      this._type = parseType(schema);
    }

    this._buf = new Uint8Array(opts.blockSize || 65536);
    this._codec = opts.codec || 'null';
    this._syncMarker = opts.syncMarker || randomFillSync(new Uint8Array(16));

    this._metadata = opts.metadata || {};
    if (!MAP_BYTES_TYPE.isValid(this._metadata)) {
      throw new Error('invalid metadata');
    }

    const codec = this._codec;
    const compress = (opts.codecs || BlockEncoder.getDefaultCodecs())[codec];
    if (!compress) {
      throw new Error(`unsupported codec: ${codec}`);
    }

    this._compress = compress;
    if (opts.omitHeader !== undefined) {
      // Legacy option.
      opts.writeHeader = opts.omitHeader ? 'never' : 'auto';
    }
    switch (opts.writeHeader) {
      case false:
      case 'never':
        break;
      // Backwards-compatibility (eager default would be better).
      case undefined:
      case 'auto':
        this._needHeader = true;
        break;
      default:
        this._writeHeader();
    }

    this.on('finish', () => {
      this._finished = true;
      if (this._blockCount) {
        this._flushChunk();
      } else if (this._needPush) {
        this.push(null);
      }
    });

    this.on('typeError', (err: Error) => {
      this.emit('error', err);
    });
  }

  static defaultCodecs(): Codecs {
    return {
      null(buf, cb) {
        cb(null, buf);
      },
    };
  }

  static getDefaultCodecs(): Codecs {
    return BlockEncoder.defaultCodecs();
  }

  private _writeHeader(): void {
    const schema = JSON.stringify(
      this._schema ? this._schema : this._type.schema({exportAttrs: true})
    );
    const meta = Object.defineProperties(
      {
        'avro.schema': ENCODER.encode(schema),
        'avro.codec': ENCODER.encode(this._codec),
      },
      Object.getOwnPropertyDescriptors(this._metadata)
    );
    const header = {magic: MAGIC_BYTES, meta, sync: this._syncMarker};
    this.push(HEADER_TYPE.binaryEncode(header));
  }

  override _write(val: unknown, _encoding: BufferEncoding, cb: Callback): void {
    if (this._needHeader) {
      this._writeHeader();
      this._needHeader = false;
    }

    let flushing = false;
    if (this._blockCount === this._maxBlockCount) {
      this._flushChunk(cb);
      flushing = true;
      this._buf = new Uint8Array(this._buf.length);
      this._pos = 0;
    }
    let offset = encodeValue(this, this._type, this._buf, this._pos, val);
    if (offset !== undefined && offset < 0) {
      if (this._pos) {
        this._flushChunk(cb);
        flushing = true;
      }
      const len = this._buf.length - this._pos - offset;
      this._buf = new Uint8Array(
        len > this._buf.length ? 2 * len : this._buf.length
      );
      this._pos = 0;
      offset = encodeValue(this, this._type, this._buf, this._pos, val);
    }
    if (offset !== undefined) {
      this._pos = offset;
      this._blockCount++;
    }
    if (!flushing) {
      cb();
    }
  }

  private _flushChunk(cb: Callback = () => {}): void {
    this._compress(
      this._buf.subarray(0, this._pos),
      this._createBlockCallback(this._pos, cb)
    );
    this._blockCount = 0;
  }

  override _read(): void {
    const data = this._queue.pop();
    if (!data) {
      if (this._finished && !this._pending) {
        process.nextTick(() => {
          this.push(null);
        });
      } else {
        this._needPush = true;
      }
      return;
    }

    this.push(LONG_TYPE.binaryEncode(data.count));
    this.push(LONG_TYPE.binaryEncode(data.buf.length));
    this.push(data.buf);
    this.push(this._syncMarker);

    if (!this._finished) {
      data.cb();
    }
  }

  private _createBlockCallback(size: number, cb: Callback): CodecCallback {
    const index = this._index++;
    const count = this._blockCount;
    this._pending++;

    return (cause, data) => {
      if (cause || !data) {
        const err = new Error(`${this._codec} codec compression error`);
        err.cause = cause;
        this.emit('error', err);
        return;
      }
      this._pending--;
      this.emit('block', new BlockInfo(count, size, data.length));
      this._queue.push(new BlockData(index, data, cb, count));
      if (this._needPush) {
        this._needPush = false;
        this._read();
      }
    };
  }
}

// Helpers.

function append(
  buf: Uint8Array,
  pos: number,
  chunk: Uint8Array
): Uint8Array<ArrayBuffer> {
  const next = new Uint8Array(buf.length - pos + chunk.length);
  next.set(buf.subarray(pos));
  next.set(chunk, buf.length - pos);
  return next;
}

// Negative offsets indicate how many more bytes the value needs.
function encodeValue(
  encoder: Duplex,
  type: Type,
  buf: Uint8Array,
  pos: number,
  val: unknown
): number | undefined {
  try {
    return type.binaryEncodeAt(val, buf, pos);
  } catch (err) {
    encoder.emit('typeError', err, val, type);
    return undefined;
  }
}

function createReader(writer: Type, noDecode: boolean, reader?: Type): Reader {
  if (noDecode) {
    return (buf, pos) => {
      const offset = writer.binarySkipAt(buf, pos);
      return {
        offset,
        value: offset < 0 ? undefined : buf.subarray(pos, offset),
      };
    };
  }
  if (reader) {
    const resolver = reader.createResolver(writer);
    return (buf, pos) => reader.binaryDecodeAt(buf, pos, resolver);
  }
  return (buf, pos) => writer.binaryDecodeAt(buf, pos);
}

/** Summary information about a block. */
class BlockInfo {
  readonly valueCount: number;
  readonly rawDataLength: number;
  readonly compressedDataLength: number;
  constructor(count: number, raw: number, compressed: number) {
    this.valueCount = count;
    this.rawDataLength = raw;
    this.compressedDataLength = compressed;
  }
}

/**
 * An indexed block.
 *
 * This can be used to preserve block order since compression and decompression
 * can cause some blocks to be returned out of order.
 */
class BlockData {
  readonly index: number;
  readonly buf: Uint8Array;
  readonly cb: Callback;
  readonly count: number;
  constructor(index: number, buf: Uint8Array, cb: Callback, count: number) {
    this.index = index;
    this.buf = buf;
    this.cb = cb;
    this.count = count;
  }
}

export function __setMaxBlockCount(n: number): void {
  if (!Number.isInteger(n) || n < 1 || n > 4503599627370495) {
    throw new Error('invalid block count limit');
  }
  maxBlockCount = n;
}
