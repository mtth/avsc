# Publishing a beta

Configure npm trusted publishing for `@avro/types`, `@avro/idl` and
`@avro/streams` before enabling CI staging. Use GitHub Actions, repository
`mtth/avsc`, workflow `ci.yaml`. Allow staging only. Leave direct
publishing and dist-tag management disabled.

Each successful `master` build creates a `v6.0.0-beta.N` tag and stages
the three packages on npm. If a stage job fails, rerun just the failed
jobs. Rerunning the whole workflow reuses the tag and skips staging.

In npm's **Staged Packages** tab, approve the same beta version for all
three packages with the `next` tag. Approve `@avro/types` first if doing
this individually. Check that all three succeeded and reject superseded
betas. The 1.x packages stay on `latest` and `avsc` is unchanged.
