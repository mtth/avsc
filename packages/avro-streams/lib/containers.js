// TODO: Add streams which prefix each record with its length.

'use strict';

/**
 * This module defines custom streams to write and read Avro files.
 *
 * In particular, the `Block{En,De}coder` streams are able to deal with Avro
 * container files without depending on the filesystem.
 */

const OrderedQueue = require('./queue');
const types = require('#types');
const {randomFillSync} = require('node:crypto');
const stream = require('node:stream');

const DECODER = new TextDecoder();
const ENCODER = new TextEncoder();

let OPTS = {namespace: 'org.apache.avro.file', registry: {}};

let LONG_TYPE = types.parseType('long', OPTS);

let MAP_BYTES_TYPE = types.parseType({type: 'map', values: 'bytes'}, OPTS);

let HEADER_TYPE = types.parseType(
  {
    name: 'Header',
    type: 'record',
    fields: [
      {name: 'magic', type: {type: 'fixed', name: 'Magic', size: 4}},
      {name: 'meta', type: MAP_BYTES_TYPE},
      {name: 'sync', type: {type: 'fixed', name: 'Sync', size: 16}},
    ],
  },
  OPTS
);

let BLOCK_TYPE = types.parseType(
  {
    name: 'Block',
    type: 'record',
    fields: [
      {name: 'count', type: 'long'},
      {name: 'data', type: 'bytes'},
      {name: 'sync', type: 'Sync'},
    ],
  },
  OPTS
);

// Records can occupy zero bytes, so block size alone cannot bound the count.
let maxBlockCount = 10000000;

// First 4 bytes of an Avro object container file.
let MAGIC_BYTES = ENCODER.encode('Obj\x01');

/** Duplex stream for decoding fragments. */
class RawDecoder extends stream.Duplex {
  constructor(schema, opts) {
    opts = opts || {};

    let noDecode = !!opts.noDecode;
    super({
      readableObjectMode: !noDecode,
      allowHalfOpen: false,
    });

    this._type = types.parseType(schema);
    this._buf = new Uint8Array(0);
    this._pos = 0;
    this._writeCb = null;
    this._needPush = false;
    this._readValue = createReader(this._type, noDecode);
    this._finished = false;

    this.on('finish', function () {
      this._finished = true;
      this._read();
    });
  }

  _write(chunk, encoding, cb) {
    // Store the write callback and call it when we are done decoding all
    // records in this chunk. If we call it right away, we risk loading the
    // entire input in memory. We only need to store the latest callback since
    // the stream API guarantees that `_write` won't be called again until we
    // call the previous.
    this._writeCb = cb;

    this._buf = append(this._buf, this._pos, chunk);
    this._pos = 0;
    if (this._needPush) {
      this._needPush = false;
      this._read();
    }
  }

  _read() {
    this._needPush = false;

    let result;
    try {
      result = this._readValue(this._buf, this._pos);
    } catch (err) {
      if (this._writeCb) {
        this._writeCb(err);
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

/** Duplex stream for decoding object container files. */
class BlockDecoder extends stream.Duplex {
  constructor(opts) {
    opts = opts || {};

    let noDecode = !!opts.noDecode;
    super({
      allowHalfOpen: true, // For async decompressors.
      readableObjectMode: !noDecode,
    });

    this._rType =
      opts.readerSchema !== undefined
        ? types.parseType(opts.readerSchema)
        : undefined;
    this._wType = null;
    this._codecs = opts.codecs;
    this._codec = undefined;
    this._parseHook = opts.parseHook;
    this._buf = new Uint8Array(0);
    this._pos = 0;
    this._maxBlockCount = maxBlockCount;
    this._block = null;
    this._blockPos = 0;
    this._chunkCb = null;
    this._syncMarker = null;
    this._readValue = null;
    this._noDecode = noDecode;
    this._queue = new OrderedQueue();
    this._decompress = null; // Decompression function.
    this._index = 0; // Next block index.
    this._remaining = undefined; // In the current block.
    this._needPush = false;
    this._finished = false;

    this.on('finish', function () {
      this._finished = true;
      if (this._needPush) {
        this._read();
      }
    });
  }

  static defaultCodecs() {
    return {
      null: function (buf, cb) {
        cb(null, buf);
      },
    };
  }

  static getDefaultCodecs() {
    return BlockDecoder.defaultCodecs();
  }

  _decodeHeader() {
    const buf = this._buf;
    if (buf.length < MAGIC_BYTES.length) {
      return false;
    }
    if (Buffer.compare(MAGIC_BYTES, buf.subarray(0, MAGIC_BYTES.length))) {
      throw new Error('invalid magic bytes');
    }

    const {value: header, offset} = HEADER_TYPE.binaryDecodeAt(buf);
    if (offset < 0) {
      return false;
    }
    this._pos = offset;

    this._codec = DECODER.decode(header.meta['avro.codec']) || 'null';
    let codecs = this._codecs || BlockDecoder.getDefaultCodecs();
    this._decompress = codecs[this._codec];
    if (!this._decompress) {
      throw new Error(`unknown codec: ${this._codec}`);
    }

    let schema = JSON.parse(DECODER.decode(header.meta['avro.schema']));
    if (this._parseHook) {
      schema = this._parseHook(schema);
    }
    this._wType = types.parseType(schema);
    this._readValue = createReader(this._wType, this._noDecode, this._rType);
    this._syncMarker = header.sync;
    return header;
  }

  _write(chunk, encoding, cb) {
    this._buf = append(this._buf, 0, chunk);

    let header;
    try {
      header = this._decodeHeader();
    } catch (err) {
      cb(err);
      return;
    }
    if (!header) {
      process.nextTick(cb);
      return;
    }
    this.emit('metadata', this._wType, this._codec, header);

    // We got the header, switch to block decoding mode. Also, call it directly
    // in case we already have all the data (in which case `_write` wouldn't get
    // called anymore).
    this._write = this._writeChunk;
    this._write(new Uint8Array(0), encoding, cb);
  }

  _final(cb) {
    cb(this._syncMarker ? null : new Error('invalid header'));
  }

  _destroy(err, cb) {
    // Queued blocks and late codec callbacks can no longer finish this write.
    if (this._chunkCb) {
      this._chunkCb(err || new Error('decoder destroyed'));
    }
    cb(err);
  }

  _writeChunk(chunk, encoding, cb) {
    this._buf = append(this._buf, this._pos, chunk);
    this._pos = 0;

    let nBlocks = 1;
    const chunkCb = (err) => {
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
        if (itemCount.offset < 0) {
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
        if (offset < 0) {
          break;
        }
        if (length < 0) {
          throw new Error('invalid block length');
        }
        const end = offset + length;
        const next = end + this._syncMarker.length;
        if (next > buf.length) {
          break;
        }
        if (Buffer.compare(this._syncMarker, buf.subarray(end, next))) {
          throw new Error('invalid sync marker');
        }
        data = buf.slice(offset, end);
        this._pos = next;
      } catch (err) {
        chunkCb(
          count === undefined
            ? new Error('invalid block count', {cause: err})
            : err
        );
        return;
      }
      nBlocks++;
      this._decompress(
        data,
        this._createBlockCallback(data.length, count, chunkCb)
      );
      if (!this._chunkCb) {
        return; // Synchronous decompression triggered a read error.
      }
    }
    chunkCb();
  }

  _createBlockCallback(size, count, cb) {
    let self = this;
    let index = this._index++;

    return function (cause, data) {
      if (self.destroyed) {
        return;
      }
      if (cause) {
        let err = new Error(`${self._codec} codec decompression error`);
        err.cause = cause;
        self.emit('error', err);
        cb();
      } else {
        self.emit('block', new BlockInfo(count, data.length, size));
        self._queue.push(new BlockData(index, data, cb, count));
        if (self._needPush) {
          self._read();
        }
      }
    };
  }

  _read() {
    this._needPush = false;

    while (!this._remaining) {
      let data = this._queue.pop();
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
      result = this._readValue(this._block, this._blockPos);
      if (result.offset < 0) {
        throw new Error('truncated block');
      }
      this._blockPos = result.offset;
    } catch (err) {
      this._remaining = 0;
      if (this._chunkCb) {
        this._chunkCb(err);
      } else {
        this.destroy(err);
      }
      return;
    }
    this.push(result.value);
  }
}

/** Duplex stream for encoding. */
class RawEncoder extends stream.Transform {
  constructor(schema, opts) {
    opts = opts || {};

    super({
      writableObjectMode: true,
      allowHalfOpen: false,
    });

    this._type = types.parseType(schema);
    this._buf = new Uint8Array(opts.batchSize || 65536);
    this._pos = 0;

    this.on('typeError', function (err) {
      this.emit('error', err);
    });
  }

  _transform(val, encoding, cb) {
    let offset = encodeValue(this, val);
    if (offset < 0) {
      // Only the bytes before this value belong to the completed batch.
      if (this._pos) {
        this.push(this._buf.slice(0, this._pos));
      }
      const len = this._buf.length - this._pos - offset;
      if (len > this._buf.length) {
        this._buf = new Uint8Array(2 * len);
      }
      this._pos = 0;
      offset = encodeValue(this, val);
    }
    if (offset !== undefined) {
      this._pos = offset;
    }
    cb();
  }

  _flush(cb) {
    if (this._pos) {
      this.push(this._buf.subarray(0, this._pos));
    }
    cb();
  }
}

/**
 * Duplex stream to write object container files.
 *
 * @param schema
 * @param opts {Object}
 *
 *  + `blockSize`, uncompressed.
 *  + `codec`
 *  + `codecs`
 *  + `metadata``
 *  + `noCheck`
 *  + `omitHeader`, useful to append to an existing block file.
 */
class BlockEncoder extends stream.Duplex {
  constructor(schema, opts) {
    opts = opts || {};

    super({
      allowHalfOpen: true, // To support async compressors.
      writableObjectMode: true,
    });

    let type;
    if (types.isType(schema)) {
      type = schema;
      schema = undefined;
    } else {
      // Keep full schema to be able to write it to the header later.
      type = types.parseType(schema);
    }

    this._schema = schema;
    this._type = type;
    this._buf = new Uint8Array(opts.blockSize || 65536);
    this._pos = 0;
    this._codecs = opts.codecs;
    this._codec = opts.codec || 'null';
    this._maxBlockCount = maxBlockCount;
    this._blockCount = 0;
    this._syncMarker = opts.syncMarker || randomFillSync(new Uint8Array(16));
    this._queue = new OrderedQueue();
    this._index = 0;
    this._pending = 0;
    this._finished = false;
    this._needHeader = false;
    this._needPush = false;

    this._metadata = opts.metadata || {};
    if (!MAP_BYTES_TYPE.isValid(this._metadata)) {
      throw new Error('invalid metadata');
    }

    let codec = this._codec;
    this._compress = (this._codecs || BlockEncoder.getDefaultCodecs())[codec];
    if (!this._compress) {
      throw new Error(`unsupported codec: ${codec}`);
    }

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

    this.on('finish', function () {
      this._finished = true;
      if (this._blockCount) {
        this._flushChunk();
      } else if (this._finished && this._needPush) {
        // We don't need to check `_isPending` since `_blockCount` is always
        // positive after the first flush.
        this.push(null);
      }
    });

    this.on('typeError', function (err) {
      this.emit('error', err);
    });
  }

  static defaultCodecs() {
    return {
      null: function (buf, cb) {
        cb(null, buf);
      },
    };
  }

  static getDefaultCodecs() {
    return BlockEncoder.defaultCodecs();
  }

  _writeHeader() {
    let schema = JSON.stringify(
      this._schema ? this._schema : this._type.schema({exportAttrs: true})
    );
    const meta = Object.defineProperties(
      {
        'avro.schema': ENCODER.encode(schema),
        'avro.codec': ENCODER.encode(this._codec),
      },
      Object.getOwnPropertyDescriptors(this._metadata)
    );
    let Header = HEADER_TYPE.recordConstructor;
    let header = new Header(MAGIC_BYTES, meta, this._syncMarker);
    this.push(HEADER_TYPE.binaryEncode(header));
  }

  _write(val, encoding, cb) {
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
    let offset = encodeValue(this, val);
    if (offset < 0) {
      if (this._pos) {
        this._flushChunk(cb);
        flushing = true;
      }
      const len = this._buf.length - this._pos - offset;
      this._buf = new Uint8Array(
        len > this._buf.length ? 2 * len : this._buf.length
      );
      this._pos = 0;
      offset = encodeValue(this, val);
    }
    if (offset !== undefined) {
      this._pos = offset;
      this._blockCount++;
    }
    if (!flushing) {
      cb();
    }
  }

  _flushChunk(cb) {
    this._compress(
      this._buf.subarray(0, this._pos),
      this._createBlockCallback(this._pos, cb)
    );
    this._blockCount = 0;
  }

  _read() {
    let self = this;
    let data = this._queue.pop();
    if (!data) {
      if (this._finished && !this._pending) {
        process.nextTick(() => {
          self.push(null);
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

  _createBlockCallback(size, cb) {
    let self = this;
    let index = this._index++;
    let count = this._blockCount;
    this._pending++;

    return function (cause, data) {
      if (cause) {
        let err = new Error(`${self._codec} codec compression error`);
        err.cause = cause;
        self.emit('error', err);
        return;
      }
      self._pending--;
      self.emit('block', new BlockInfo(count, size, data.length));
      self._queue.push(new BlockData(index, data, cb, count));
      if (self._needPush) {
        self._needPush = false;
        self._read();
      }
    };
  }
}

// Helpers.

function append(buf, pos, chunk) {
  const next = new Uint8Array(buf.length - pos + chunk.length);
  next.set(buf.subarray(pos));
  next.set(chunk, buf.length - pos);
  return next;
}

// Negative offsets indicate how many more bytes the value needs.
function encodeValue(encoder, val) {
  try {
    return encoder._type.binaryEncodeAt(val, encoder._buf, encoder._pos);
  } catch (err) {
    encoder.emit('typeError', err, val, encoder._type);
    return undefined;
  }
}

function createReader(writer, noDecode, reader) {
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
  constructor(count, raw, compressed) {
    this.valueCount = count;
    this.rawDataLength = raw;
    this.compressedDataLength = compressed;
  }
}

/**
 * An indexed block.
 *
 * This can be used to preserve block order since compression and decompression
 * can cause some some blocks to be returned out of order.
 */
class BlockData {
  constructor(index, buf, cb, count) {
    this.index = index;
    this.buf = buf;
    this.cb = cb;
    this.count = count;
  }
}

function setMaxBlockCount(n) {
  if (!Number.isInteger(n) || n < 1 || n > 4503599627370495) {
    throw new Error('invalid block count limit');
  }
  maxBlockCount = n;
}

module.exports = {
  BLOCK_TYPE, // For tests.
  HEADER_TYPE, // Idem.
  MAGIC_BYTES, // Idem.
  streams: {
    __setMaxBlockCount: setMaxBlockCount,
    BlockDecoder,
    BlockEncoder,
    RawDecoder,
    RawEncoder,
  },
};
