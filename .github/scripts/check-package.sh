#!/usr/bin/env bash

# Check the self-contained avsc and types packages, their TypeScript APIs,
# and the standalone streams package with its single types dependency.

set -o errexit
set -o nounset
set -o pipefail
shopt -s inherit_errexit
shopt -s nullglob

install_package() ( # source name destination /
	local source="$1" name="$2" destination="$3"

	mkdir "$destination"
	(cd "$source" && npm pack --silent --pack-destination "$destination")
	cd "$destination"
	printf '%s\n' '{"private":true}' >package.json
	npm install --offline --ignore-scripts --omit=dev --no-audit --no-fund \
			./*.tgz
	node "$root/.github/scripts/check-package.mjs" "$destination" "$name"
)

main() { # /
	local root="$PWD" module

	# Keep the two installs isolated from each other and from the checkout.
	consumer="$(mktemp -d)"
	trap 'rm -rf -- "$consumer"' EXIT
	install_package "$root" avsc "$consumer/avsc"
	cd "$consumer/avsc"

	cat >consumer.ts <<-'TS'
		import avro, {parseType} from 'avsc';
		import assert from 'node:assert/strict';

		assert.equal(typeof avro.streams.BlockEncoder, 'function');
		assert.equal(typeof avro.readSchema, 'function');
		assert.equal(parseType, avro.parseType);
		const type = parseType<{name: string}>({
		  type: 'record',
		  name: 'Pet',
		  fields: [{name: 'name', type: 'string'}],
		});
		const pet = {name: 'Ada'};
		assert.equal(type.binaryDecode(type.binaryEncode(pet)).name, pet.name);
	TS

	install_package "$root/packages/avro-types" @avro/types "$consumer/portable"
	cd "$consumer/portable"
	cat >portable.ts <<-'TS'
		import {parseType, isType} from '@avro/types';

		const type = parseType('string');
		const value = 'a long string with non-ASCII bytes: \u2603';
		const encoded = type.binaryEncode(value);
		const bytes = parseType('bytes');
		const data = Uint8Array.from({length: 256}, (_, i) => i);
		const digest = Array.from(parseType('int').fingerprint(),
		  byte => byte.toString(16).padStart(2, '0')).join('');
		if (!isType(type, 'string') ||
		    type.binaryDecode(encoded) !== value ||
		    type.binarySkipAt(encoded) !== encoded.length ||
		    bytes.compare(bytes.jsonDecode(bytes.jsonEncode(data)), data) !== 0 ||
		    digest !== 'ef524ea1b91e73173d938ade36c1db32' ||
		    !type.equals(parseType('string'))) {
		  throw new Error('invalid portable types');
		}
	TS
	node "$root/.github/scripts/check-portable.mjs"

	for module in commonjs module; do
		cd "$consumer/avsc"
		printf '{"type":"%s"}\n' "$module" >package.json
		"$root/node_modules/.bin/tsc" --strict --module nodenext --types node \
				--typeRoots ./types consumer.ts
		node consumer.js

		cd "$consumer/portable"
		printf '{"type":"%s"}\n' "$module" >package.json
		"$root/node_modules/.bin/tsc" --strict --module nodenext --lib es2022 \
				--typeRoots ./empty portable.ts
		node portable.js
	done

	# Also verify that types from the standalone package work with Node streams.
	cd "$consumer/avsc"
	npm install --offline --ignore-scripts --omit=dev --no-audit --no-fund \
			./*.tgz ../portable/*.tgz
	cat >mixed.ts <<-'TS'
		import {parseType} from '@avro/types';
		import avro from 'avsc';
		import assert from 'node:assert/strict';

		const type = parseType('string');
		const encoder = new avro.streams.BlockEncoder(type);
		assert(avro.isType(type));
		const decoder = new avro.streams.BlockDecoder({readerSchema: type});
		encoder.pipe(decoder);
		encoder.end('hello');
		assert.deepEqual(await decoder.toArray(), ['hello']);
	TS
	"$root/node_modules/.bin/tsc" --strict --module nodenext --types node \
			--typeRoots ./types mixed.ts
	node mixed.js

	# pnpm resolves the workspace dependency to a published version range.
	mkdir "$consumer/streams"
	(cd "$root/packages/avro-streams" && pnpm pack --pack-destination "$consumer/streams")
	cd "$consumer/streams"
	printf '%s\n' '{"private":true,"type":"module"}' >package.json
	npm install --offline --ignore-scripts --omit=dev --no-audit --no-fund \
			./*.tgz ../portable/*.tgz
	cat >streams.ts <<-'TS'
		import assert from 'node:assert/strict';
		import avro from '@avro/streams';
		import {parseType} from '@avro/types';

		const {streams} = avro;
		const type = parseType('string');
		const encoder = new streams.BlockEncoder(type);
		const decoder = encoder.pipe(new streams.BlockDecoder({noDecode: true}));
		encoder.end('hello');
		const bytes = Buffer.concat(await decoder.toArray());
		assert.equal(type.binarySkipAt(bytes), bytes.length);
		assert.equal(type.binaryDecode(bytes), 'hello');
	TS
	"$root/node_modules/.bin/tsc" --strict --module nodenext --types node \
			--typeRoots ../avsc/types streams.ts
	node streams.js
}

main "$@"
