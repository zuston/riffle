FROM rust:1.89-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
RUN rustup toolchain install "$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)" --profile minimal
COPY riffle-server riffle-server
COPY riffle-coordinator riffle-coordinator
COPY riffle-client riffle-client
COPY riffle-ctl riffle-ctl
COPY riffle-proto riffle-proto
ENV CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
RUN cargo build --locked -p riffle-server --bin riffle-server \
        --no-default-features --features logforth,jemalloc,io-uring,gcs,s3 \
    && cargo build --locked -p riffle-coordinator --bin riffle-coordinator \
        --no-default-features --features logforth

FROM scratch AS binaries
COPY --from=builder /src/target/debug/riffle-server /src/target/debug/riffle-coordinator /

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends libssl3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=binaries /riffle-server /riffle-coordinator /usr/local/bin/
USER 65532:65532
