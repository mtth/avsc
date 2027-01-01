import {streams as standalone} from '@avro/streams';

import {parseType, streams} from '../index';

const type = parseType<string>('string');
const codecs: streams.Codecs = {
  identity(bytes, done) {
    done(null, bytes);
  },
};
const encoder: standalone.BlockEncoder = new streams.BlockEncoder(type, {
  codec: 'identity',
  codecs,
  metadata: {source: new Uint8Array(1)},
});
encoder.pipe(new standalone.BlockDecoder({codecs, readerSchema: type}));
new streams.RawEncoder(type, {batchSize: 32}).pipe(
  new streams.RawDecoder(type, {noDecode: true})
);

// @ts-expect-error Container metadata values must be bytes.
new streams.BlockEncoder(type, {metadata: {source: 'text'}});
// @ts-expect-error Raw streams do not support compression.
new streams.RawEncoder(type, {codec: 'identity'});
