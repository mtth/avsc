import {
  createFileDecoder,
  createFileEncoder,
  extractFileHeader,
  type FileHeader,
  type RawFileHeader,
  type Schema,
  type streams,
} from '..';

const encoder: streams.BlockEncoder = createFileEncoder('pets.avro', 'string', {
  codec: 'null',
});
const decoder: streams.BlockDecoder = createFileDecoder('pets.avro');
decoder.pipe(encoder);

const decoded = extractFileHeader('pets.avro');
if (decoded) {
  decoded.meta['avro.schema'] satisfies Schema;
  decoded.meta['avro.codec'] satisfies string | undefined;
}
const raw = extractFileHeader('pets.avro', {decode: false, size: 4});
raw?.meta['avro.schema'] satisfies Uint8Array | undefined;
declare const decode: boolean;
extractFileHeader('pets.avro', {decode}) satisfies
  FileHeader | RawFileHeader | null;

// @ts-expect-error A non-container file has no header.
void decoded.meta;
// @ts-expect-error Raw metadata is not decoded.
raw?.meta['avro.codec'] satisfies string | undefined;
// @ts-expect-error The initial read size must be numeric.
extractFileHeader('pets.avro', {size: 'small'});
// @ts-expect-error Compression is selected by the encoder.
createFileDecoder('pets.avro', {codec: 'null'});
