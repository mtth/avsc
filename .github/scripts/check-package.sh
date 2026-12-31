#!/usr/bin/env bash

# Check that each packed library installs without production dependencies and
# that TypeScript consumers can round-trip a record using CommonJS and ESM.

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
		import avro from 'avsc';
		import assert from 'node:assert/strict';

		assert.equal(typeof avro.streams.BlockEncoder, 'function');
		assert.equal(typeof avro.readSchema, 'function');
		const type = avro.Type.forSchema({
		  type: 'record',
		  name: 'Pet',
		  fields: [{name: 'name', type: 'string'}],
		});
		const pet = {name: 'Ada'};
		assert.equal(type.fromBuffer(type.toBuffer(pet)).name, pet.name);
	TS

	install_package "$root/packages/avro-types" @avro/types "$consumer/portable"
	cd "$consumer/portable"
	cat >portable.ts <<-'TS'
		import {Type, types} from '@avro/types';

		const type = Type.forSchema('string');
		const value = 'a long string with non-ASCII bytes: \u2603';
		const bytes = Type.forSchema('bytes');
		const data = Uint8Array.from({length: 256}, (_, i) => i);
		const digest = Array.from(Type.forSchema('int').fingerprint(),
		  byte => byte.toString(16).padStart(2, '0')).join('');
		if (!(type instanceof types.StringType) ||
		    type.fromBuffer(type.toBuffer(value)) !== value ||
		    bytes.compare(bytes.fromString(bytes.toString(data)), data) !== 0 ||
		    digest !== 'ef524ea1b91e73173d938ade36c1db32' ||
		    !type.equals(Type.forSchema('string'))) {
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
		import {Type} from '@avro/types';
		import avro from 'avsc';
		import assert from 'node:assert/strict';

		const type = Type.forSchema('string');
		const encoder = new avro.streams.BlockEncoder(type);
		assert(avro.Type.isType(type));
		encoder.end('hello');
	TS
	"$root/node_modules/.bin/tsc" --strict --module nodenext --types node \
			--typeRoots ./types mixed.ts
	node mixed.js
}

main "$@"
