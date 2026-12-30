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
	npm pack --ignore-scripts --silent --pack-destination "$consumer"
	cd "$consumer"
	printf '%s\n' '{"private":true}' >package.json
	npm install --offline --ignore-scripts --omit=dev --no-audit --no-fund \
			./avsc-*.tgz

	node <<-'JS'
		const assert = require('node:assert/strict');
		const manifest = require('./node_modules/avsc/package.json');
		for (const key of ['dependencies', 'optionalDependencies', 'peerDependencies',
		                   'bundledDependencies', 'bundleDependencies']) {
		  assert.deepEqual(Object.keys(manifest[key] || {}), [], key);
		}
		assert.deepEqual(Object.keys(require('./package-lock.json').packages).sort(),
		                 ['', 'node_modules/avsc']);
	JS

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

	for module in commonjs module; do
		printf '{"type":"%s"}\n' "$module" >package.json
		"$root/node_modules/.bin/tsc" --strict --module nodenext --types node \
				--typeRoots "$root/node_modules/@types" consumer.ts
		node consumer.js
	done
}

main "$@"
