# Releasing Strom

Release `strom-core`, `strom-micrometer` and `strom-monitor` together under
`io.github.strom-kt`. The example stays local. A release tag stages all three libraries for
review in the [Central Portal](https://central.sonatype.com/publishing/deployments).
Publishing requires a separate confirmation there.

## One-time setup

1. Verify the `io.github.strom-kt` namespace and create a Central Portal user token.
2. Create a [PGP signing key](https://central.sonatype.org/publish/requirements/gpg/)
   and distribute the public key to a supported keyserver. Use an identity you
   are comfortable making public.
3. Create the `maven-central` GitHub Actions environment, restrict deployments to
   release tags and configure the following environment secrets:

| Secret | Value |
| --- | --- |
| `MAVEN_CENTRAL_USERNAME` | Portal token username |
| `MAVEN_CENTRAL_PASSWORD` | Portal token password |
| `SIGNING_KEY` | ASCII-armored private signing key, including header and footer |
| `SIGNING_PASSWORD` | Signing key passphrase |

## Reviewing public API changes

`./gradlew build` checks each published module against its `api/*.api` baseline.
Run `./gradlew checkKotlinAbi` to check just the binary interfaces. The check flags
additions as well as potential breaks. Review the diff before accepting a change:
removing a method or changing its signature can break already compiled callers.

For an intentional change, run `./gradlew updateKotlinAbi`, review `git diff -- '*/api/*.api'`
and commit the updated baselines with the code. Updating the files records the new
interface; it does not make a breaking change compatible.

## Release checklist

1. Run `./gradlew build publishAllPublicationsToPreviewRepository` on JDK 17.
   Inspect the snapshot under `build/preview/io/github/strom-kt/`. Check all three
   libraries' POMs, JARs, sources and documentation. This task never uploads.
2. Confirm the sources can be distributed publicly. Tag the reviewed commit
   `vMAJOR.MINOR.PATCH` (for example, `v0.1.0`) and push that tag. The workflow
   tests the commit, then uses the tag without `v` as `releaseVersion` for all three
   libraries. Only the staging job needs the environment secrets.
3. Wait for Central validation. Confirm all coordinates and the dependencies from
   Micrometer and Monitor to the same version of core. Drop the deployment if anything is
   wrong. Click **Publish** only when ready: released versions are immutable.
4. Verify the released artifacts resolve from Maven Central. Update installation
   versions in the root and module READMEs, remove unreleased labels for the
   published features and advance the development snapshot in `build.gradle.kts`.
