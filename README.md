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

The default `npm install avsc` installs the stable 5.x package. The 6.x
packages on this branch require Node.js 22 or newer.

The standalone packages have a new API in 6.x. To try the beta, install
the packages you need using the `next` tag. Unqualified installs still
select the original 1.x packages.

```sh
$ npm install @avro/types@next @avro/idl@next @avro/streams@next
```

The portable `@avro/types` package supports browsers and Node.js without
Node.js polyfills or type declarations. It replaces the temporary
`avsc/types` entry point.

```js
import {parseType} from '@avro/types';

const type = parseType('string');
const bytes = type.binaryEncode('hello');
```

The `avsc` package includes streams and file operations and requires Node.js.
The Blob encoder and decoder have been removed. Internal paths such as
`avsc/lib/types` are no longer exported.


## Documentation

+ [Home][home]
+ [API](https://github.com/mtth/avsc/wiki/API)
+ [Quickstart](https://github.com/mtth/avsc/wiki/Quickstart)
+ [Advanced usage](https://github.com/mtth/avsc/wiki/Advanced-usage)
+ [Benchmarks][benchmarks]


## Examples

```javascript
const avro = require('avsc');
```

+ Encode and decode values from a known schema:

  ```javascript
  const type = avro.Type.forSchema({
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

  const buf = type.toBuffer({kind: 'CAT', name: 'Albert'}); // Encoded buffer.
  const val = type.fromBuffer(buf); // = {kind: 'CAT', name: 'Albert'}
  ```

  By default, decoders allow up to 10 million array elements and map entries
  per value, including skipped items. When skipping a block by byte size,
  only the declared count contributes to the limit.
  Call `avro.Type.__setMaxCollectionItems(n)` at startup to change this limit
  for all decoders.

+ Infer a value's schema and encode similar values:

  ```javascript
  const type = avro.Type.forValue({
    city: 'Cambridge',
    zipCodes: ['02138', '02139'],
    visits: 2
  });

  // We can use `type` to encode any values with the same structure:
  const bufs = [
    type.toBuffer({city: 'Seattle', zipCodes: ['98101'], visits: 3}),
    type.toBuffer({city: 'NYC', zipCodes: [], visits: 0})
  ];
  ```

+ Get a [readable stream][readable-stream] of decoded values from an Avro
  container file (see the [`BlockDecoder` API][decoder-api] for an example
  compressed using [Snappy][snappy]):

  ```javascript
  avro.createFileDecoder('./values.avro')
    .on('metadata', function (type) { /* `type` is the writer's type. */ })
    .on('data', function (val) { /* Do something with the decoded value. */ });
  ```

  By default, container blocks can hold up to 10 million records, including
  records that take zero bytes. `BlockEncoder` starts a new block at the limit.
  `BlockDecoder` rejects negative counts and counts above the limit.
  Call `avro.streams.__setMaxBlockCount(n)` at startup to change the limit for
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

The pnpm workspace separates types (`packages/avro-types`), Node.js streams
(`packages/avro-streams`), IDL (`packages/avro-idl`) and the Node.js entry point
(`packages/avsc`). The `avsc` package includes the runtime
files directly so it installs without dependencies.

Installation runs the build. To rebuild, run `pnpm run build`. This compiles
all four packages from `src/` to CommonJS and declarations in
each package’s `lib/` directory.
Tests, benchmarks and packing run the build automatically.
Run `npm pack` in `packages/avsc` to create the standalone tarball. Use
`bash .github/scripts/check-package.sh` to test the tarballs in isolation.

Runtime tests use `*.test.ts`. The build also checks the compile-only consumer
examples in `packages/avsc/test`. Each package keeps fixtures in `test/fixtures/`.
Run `pnpm --filter avsc test run` to test the Node.js entry point, `pnpm test`
for all packages with V8 coverage in each package's `out/coverage/`.
Use `pnpm --filter avsc watch` to recompile the entry point on changes.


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
