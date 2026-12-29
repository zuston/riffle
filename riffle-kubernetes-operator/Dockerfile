FROM rust:1.99.1-bookworm AS builder
WORKDIR /operator
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/operator/target \
    cargo build --release --locked && \
    cp target/release/riffle-kubernetes-operator /riffle-operator

FROM debian:bookworm-slim
COPY --from=builder /riffle-operator /usr/local/bin/riffle-operator
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/riffle-operator"]
