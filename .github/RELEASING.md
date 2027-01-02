# Publishing a beta

Successful push builds on `master` tag the tested commit as
`v6.0.0-beta.N`. Documentation-only pushes skip CI. Select an existing
tag from a successful run, add release notes in GitHub Releases, check
**Set as a pre-release** and publish. Wait for the Release workflow to
finish before announcing the packages.

The workflow publishes `@avro/types`, `@avro/idl` and `@avro/streams` to
npm under `next`. It leaves `latest` and the standalone `avsc` package
alone. The checked-in `6.0.0-beta.0` is a development placeholder.

Before the first release, configure npm trusted publishing on each of
the three packages for GitHub Actions, repository `mtth/avsc`, workflow
`release.yaml`, with direct publishing enabled. No npm token is needed.

If a publish fails partway through, rerun the failed job to reuse the
tested tarballs. It skips matching versions already on `next` and stops
on conflicting contents or a newer beta. If a fix requires new contents,
release a new tag.
