# Riffle runtime image

The image contains both `riffle-server` and `riffle-coordinator`. Choose a role by
passing its command to Docker. Both run as UID and GID `65532`, so mounted
configuration must be readable and any data and log directories must be writable
by that user.

## Build locally

Run these commands from the repository root with Docker BuildKit enabled.

```sh
docker build -f dev/docker/Dockerfile -t riffle:local .
docker run --rm riffle:local riffle-server --version
docker run --rm riffle:local riffle-coordinator --version
```

The local build uses Cargo's dev profile with debug info disabled. The server
enables `logforth,jemalloc,io-uring,gcs,s3` and omits HDFS. The coordinator is
built separately with `logforth` to keep server features out of its dependencies.

To skip compilation, supply a directory containing both Linux executables for
the target architecture, linked against libraries compatible with Debian Bookworm.
The named context replaces the Dockerfile's `binaries` stage.

```sh
docker buildx build --load -f dev/docker/Dockerfile \
  --build-context binaries=./target/release -t riffle:local .
```

## Run a role

Mount your TOML files and start each role in its own container. Set
`coordinator_quorum` in `worker.toml` to a coordinator address reachable from
the worker, such as `["coordinator:21000"]` when using the network below and
a coordinator gRPC port of 21000.

```sh
docker network create riffle
docker run -d --name coordinator --network riffle -v "$PWD/conf:/etc/riffle:ro" \
  riffle:local riffle-coordinator --config /etc/riffle/coordinator.toml
docker run -d --name worker --network riffle -v "$PWD/conf:/etc/riffle:ro" \
  riffle:local riffle-server --config /etc/riffle/worker.toml
```

## Publish a PR image

Add the `publish-image` label to a same-repository PR to publish its current
head commit. Pushing new commits while the label is present publishes each new
head. Remove the label to stop future builds. Fork and Dependabot PRs are skipped.

The [workflow](../../.github/workflows/publish-image.yaml) builds release
binaries on native Linux amd64 and arm64 runners. After both builds succeed,
it publishes one multi-platform tag and reports the verified reference in the
workflow summary.

```text
ghcr.io/<owner>/riffle:pr-<number>-<first 12 characters of the head SHA>
```

A retry skips a tag that already matches the full commit and both platforms.
If either check fails, the workflow refuses to overwrite the tag.
