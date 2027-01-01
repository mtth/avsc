'use strict';

/**
 * Node.js entry point.
 *
 * It also adds Node.js specific functionality (for example a few convenience
 * functions to read Avro files from the local filesystem).
 */

const containers = require('../../avro-streams/lib/containers'),
  specs = require('../../avro-idl/lib/specs'),
  avro = require('../../avro-types/lib'),
  fs = require('fs');

const DECODER = new TextDecoder();

/** Extract a container file's header synchronously. */
function extractFileHeader(path, opts) {
  opts = opts || {};

  let decode = opts.decode === undefined ? true : !!opts.decode;
  let buf = Buffer.alloc(Math.max(opts.size || 4096, 4));
  const fd = fs.openSync(path, 'r');

  try {
    let pos = fs.readSync(fd, buf);
    if (pos < 4 || !buf.subarray(0, 4).equals(containers.MAGIC_BYTES)) {
      return null;
    }

    let header;
    while (true) {
      const result = containers.HEADER_TYPE.binaryDecodeAt(
        buf.subarray(0, pos)
      );
      if (result.offset >= 0) {
        header = result.value;
        break;
      }
      if (pos === buf.length) {
        const larger = Buffer.alloc(2 * pos);
        larger.set(buf);
        buf = larger;
      }
      const n = fs.readSync(fd, buf, pos, buf.length - pos);
      if (!n) {
        throw new Error('invalid header');
      }
      pos += n;
    }
    if (decode !== false) {
      let meta = header.meta;
      meta['avro.schema'] = JSON.parse(DECODER.decode(meta['avro.schema']));
      if (meta['avro.codec'] !== undefined) {
        meta['avro.codec'] = DECODER.decode(meta['avro.codec']);
      }
    }
    return header;
  } finally {
    fs.closeSync(fd);
  }
}

/** Readable stream of records from a local Avro file. */
function createFileDecoder(path, opts) {
  return fs
    .createReadStream(path)
    .pipe(new containers.streams.BlockDecoder(opts));
}

/** Writable stream of records to a local Avro file. */
function createFileEncoder(path, schema, opts) {
  let encoder = new containers.streams.BlockEncoder(schema, opts);
  encoder.pipe(fs.createWriteStream(path, {defaultEncoding: 'binary'}));
  return encoder;
}

// Explicit assignments let Node identify named exports for ESM consumers.
exports.parseType = avro.parseType;
exports.inferType = avro.inferType;
exports.combineTypes = avro.combineTypes;
exports.isType = avro.isType;
exports.createLongType = avro.createLongType;
exports.LogicalType = avro.LogicalType;
exports.ValidationError = avro.ValidationError;
exports.setMaxCollectionItems = avro.setMaxCollectionItems;
exports.assembleProtocol = specs.assembleProtocol;
exports.createFileDecoder = createFileDecoder;
exports.createFileEncoder = createFileEncoder;
exports.extractFileHeader = extractFileHeader;
exports.readProtocol = specs.readProtocol;
exports.readSchema = specs.readSchema;
exports.streams = containers.streams;
