# syntax=docker/dockerfile:1
FROM rust:1.99.0-bookworm AS build
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl unzip && rm -rf /var/lib/apt/lists/*
COPY scripts/install-duckdb.sh /tmp/install-duckdb.sh
RUN sh /tmp/install-duckdb.sh
COPY scripts/install-extensions.sh /tmp/install-extensions.sh
RUN sh /tmp/install-extensions.sh
ENV DUCKDB_LIB_DIR=/usr/local/lib LD_LIBRARY_PATH=/usr/local/lib
WORKDIR /app/server
# The runtime image is optimized (the `image` profile in server/Cargo.toml). A debug
# gateway spent its whole CPU limit deriving SCRAM keys for control connections (#367).
# Its cargo caches are separate from the debug images' because the bake builds them
# concurrently, and cargo's package lock lives outside the shared registry mount.
COPY server/Cargo.toml server/Cargo.lock ./
COPY server/ops ./ops
COPY server/cli ./cli
COPY server/sdk ./sdk
COPY server/adbc ./adbc
COPY server/vendor ./vendor
RUN mkdir src && echo 'fn main() {}' > src/main.rs
RUN --mount=type=cache,id=duckfleet-registry-image,target=/usr/local/cargo/registry --mount=type=cache,id=duckfleet-target-image-${TARGETARCH},target=/app/server/target cargo build --locked --profile image && cp target/image/duckfleet-server /tmp/duckfleet-server
COPY server/src ./src
COPY docs/system-schema-v1.json /app/docs/system-schema-v1.json
ARG DUCKFLEET_BUILD_REVISION
RUN touch src/main.rs
RUN --mount=type=cache,id=duckfleet-registry-image,target=/usr/local/cargo/registry --mount=type=cache,id=duckfleet-target-image-${TARGETARCH},target=/app/server/target cargo build --locked --profile image && cp target/image/duckfleet-server /tmp/duckfleet-server

FROM build AS check
COPY infra/kubernetes/boundary /app/infra/kubernetes/boundary
RUN rustup component add rustfmt clippy
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,id=duckfleet-target-${TARGETARCH},target=/app/server/target cargo fmt --check --all && cargo clippy --locked --workspace --all-targets -- -D warnings && cargo test --locked --workspace

FROM build AS aws-credentials-check
RUN --network=none DUCKFLEET_ROLE=engine-security /tmp/duckfleet-server --extension-bundle
RUN DUCKFLEET_ROLE=engine-security /tmp/duckfleet-server --aws-credentials && DUCKFLEET_ROLE=engine-security /tmp/duckfleet-server --s3-secret-scope

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl libstdc++6 && rm -rf /var/lib/apt/lists/* && useradd -m -u 10001 duckfleet
COPY --from=build /usr/local/lib/libduckdb.so /usr/local/lib/libduckdb.so
RUN ldconfig
COPY --from=build /opt/duckdb /opt/duckdb
COPY --from=build /tmp/duckfleet-server /usr/local/bin/duckfleet-server
USER duckfleet
EXPOSE 8080
CMD ["duckfleet-server"]
