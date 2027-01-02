# Avsc [![NPM version](https://img.shields.io/npm/v/avsc.svg)](https://www.npmjs.com/package/avsc) [![Download count](https://img.shields.io/npm/dm/avsc.svg)](https://www.npmjs.com/package/avsc) [![CI](https://github.com/mtth/avsc/actions/workflows/ci.yaml/badge.svg)](https://github.com/mtth/avsc/actions/workflows/ci.yaml) [![Coverage status](https://coveralls.io/repos/mtth/avsc/badge.svg?branch=master&service=github)](https://coveralls.io/github/mtth/avsc?branch=master)

Pure JavaScript implementation of the [Avro
specification](https://avro.apache.org/docs/1.12.0/specification/).


## Features

+ Blazingly [fast and compact][benchmarks] serialization! Typically faster than
  JSON with much smaller encodings.
+ All the Avro goodness and more: [type inference][type-inference], [schema
  evolution][schema-evolution]...
+ Support for [serializing arbitrary JavaScript objects][logical-types].
+ Unopinionated [64-bit integer compatibility][custom-long].


## Installation

The default `npm install avsc` installs the stable 5.x package (see `v5.x`
branch). The 6.x packages on this branch require Node.js 22 or newer and are
still in beta. To try them out:

```sh
$ npm install @avro/types@next @avro/idl@next @avro/streams@next
```


## Documentation

+ [Home][home]
+ [API](https://github.com/mtth/avsc/wiki/API)
+ [Quickstart](https://github.com/mtth/avsc/wiki/Quickstart)
+ [Advanced usage](https://github.com/mtth/avsc/wiki/Advanced-usage)
+ [Benchmarks][benchmarks]


## Examples

+ Encode and decode values from a known schema:

  ```javascript
  import {parseType} from '@avro/types';

  const type = parseType({
    type: 'record',
    name: 'Pet',
    fields: [
      {
        name: 'kind',
        type: {type: 'enum', name: 'PetKind', symbols: ['CAT', 'DOG']}
      },
      {name: 'name', type: 'string'}
    ]
  });

  const bytes = type.binaryEncode({kind: 'CAT', name: 'Albert'});
  const pet = type.binaryDecode(bytes); // {kind: 'CAT', name: 'Albert'}
  ```

  By default, decoders allow up to 10 million array elements and map entries
  per value, including skipped items. When skipping a block by byte size,
  only the declared count contributes to the limit.
  To change this limit for all decoders, import `setMaxCollectionItems` from
  `@avro/types` and call `setMaxCollectionItems(n)` at startup.

+ Define the same schema using [Avro IDL][idl]:

  ```javascript
  import {readSchema} from '@avro/idl';
  import {parseType} from '@avro/types';

  const schema = readSchema(`
    record Pet {
      enum PetKind { CAT, DOG } kind;
      string name;
    }
  `);
  const type = parseType(schema);
  ```

+ Infer a value's schema and encode similar values:

  ```javascript
  import {inferType} from '@avro/types';

  const type = inferType({
    city: 'Cambridge',
    zipCodes: ['02138', '02139'],
    visits: 2
  });

  const encoded = [
    type.binaryEncode({city: 'Seattle', zipCodes: ['98101'], visits: 3}),
    type.binaryEncode({city: 'NYC', zipCodes: [], visits: 0})
  ];
  ```

+ Get a [readable stream][readable-stream] of decoded values from an Avro
  container file (see the [`BlockDecoder` API][decoder-api] for an example
  compressed using [Snappy][snappy]):

  ```javascript
  import {createReadStream} from 'node:fs';
  import {pipeline} from 'node:stream/promises';
  import {streams} from '@avro/streams';

  const decoder = new streams.BlockDecoder();
  decoder.on('metadata', (writer) => console.log(writer.schema()));

  await pipeline(createReadStream('./values.avro'), decoder, async (values) => {
    for await (const value of values) {
      console.log(value);
    }
  });
  ```

  By default, container blocks can hold up to 10 million records, including
  records that take zero bytes. `BlockEncoder` starts a new block at the limit.
  `BlockDecoder` rejects negative counts and counts above the limit.
  Call `streams.__setMaxBlockCount(n)` at startup to change the limit for
  new encoders and decoders. The limit must be an integer from 1 through
  `2^52 - 1` and is independent of the collection item limit.


## Development

With mise, run `mise install` and `pre-commit install` to enable local checks.
Use the latest Node.js 22, 24, or 26 release for development and the pnpm
version pinned in `package.json`. From the repository root, run

```sh
pnpm install --frozen-lockfile
pnpm run lint
pnpm test
```


[benchmarks]: https://github.com/mtth/avsc/wiki/Benchmarks
[custom-long]: https://github.com/mtth/avsc/wiki/Advanced-usage#custom-long-types
[decoder-api]: https://github.com/mtth/avsc/wiki/API#class-blockdecoderopts
[home]: https://github.com/mtth/avsc/wiki
[idl]: https://avro.apache.org/docs/current/idl.html
[logical-types]: https://github.com/mtth/avsc/wiki/Advanced-usage#logical-types
[node.js]: https://nodejs.org/en/
[readable-stream]: https://nodejs.org/api/stream.html#stream_class_stream_readable
[schema-evolution]: https://github.com/mtth/avsc/wiki/Advanced-usage#schema-evolution
[snappy]: https://avro.apache.org/docs/current/spec.html#snappy
[type-inference]: https://github.com/mtth/avsc/wiki/Advanced-usage#type-inference
