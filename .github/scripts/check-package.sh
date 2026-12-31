#!/usr/bin/env bash

# Check that the packed library installs without production dependencies and
# that TypeScript consumers can round-trip a record using CommonJS and ESM.

set -o errexit
set -o nounset
set -o pipefail
shopt -s inherit_errexit
shopt -s nullglob

main() { # /
	local root="$PWD" module

	# Isolate the consumer from the checkout's development dependencies.
	consumer="$(mktemp -d)"
	trap 'rm -rf -- "$consumer"' EXIT
	npm pack --silent --pack-destination "$consumer"
	cd "$consumer"
	printf '%s\n' '{"private":true}' >package.json
	npm install --offline --ignore-scripts --omit=dev --no-audit --no-fund \
			./avsc-*.tgz

	node "$root/.github/scripts/check-package.mjs" "$consumer"

	cat >consumer.ts <<-'TS'
		import avro from 'avsc';
		import assert from 'node:assert/strict';

		const type = avro.Type.forSchema({
		  type: 'record',
		  name: 'Pet',
		  fields: [{name: 'name', type: 'string'}],
		});
		const pet = {name: 'Ada'};
		assert.equal(type.fromBuffer(type.toBuffer(pet)).name, pet.name);
	TS

	cat >portable.ts <<-'TS'
		import {Type, types} from 'avsc/types';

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
		printf '{"type":"%s"}\n' "$module" >package.json
		"$root/node_modules/.bin/tsc" --strict --module nodenext --types node \
				--typeRoots ./types consumer.ts
		node consumer.js
		"$root/node_modules/.bin/tsc" --strict --module nodenext --lib es2022 \
				--typeRoots ./empty portable.ts
		node portable.js
	done
}

main "$@"
