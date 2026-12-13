# Multi-stage build for Linux amd64 and arm64. The default target runs Goose.
FROM rust:1-slim-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock README.md ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY xtask ./xtask

FROM builder AS cli-builder

RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p goose-cli \
    && cp target/release/goose /goose

FROM builder AS cabi-builder

RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p goose-cabi \
    && mkdir -p /out \
    && cp target/release/libgoose_dataframe.so target/release/libgoose_dataframe.a /out/

# Export the C libraries and public header with docker build --target cabi --output dist .
FROM scratch AS cabi

COPY --from=cabi-builder /out/libgoose_dataframe.so /out/libgoose_dataframe.a /lib/
COPY --from=builder /src/crates/goose-dataframe/include/goose.h /include/goose.h

# Shared runtime layer for both images: the CLI entry point is the same whether
# the binary was compiled here or copied from a release archive.
FROM debian:bookworm-slim AS base

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home goose

USER goose
WORKDIR /home/goose

# HTTP and Console and an optional fixed reverse-worker TCP port.
EXPOSE 8080 9001

ENTRYPOINT ["/usr/local/bin/goose"]
CMD ["serve", "--http", "0.0.0.0:8080"]

# Release image built from the binaries the release workflow already produced,
# instead of compiling them again here. The build context must contain
# `dist/amd64/goose` and `dist/arm64/goose`; `TARGETARCH` picks one, so a
# multi-architecture build copies files instead of compiling Rust under
# emulation. Build it with `--target release`.
FROM scratch AS release-binaries

ARG TARGETARCH
COPY dist/${TARGETARCH}/goose /goose

FROM base AS release

COPY --from=release-binaries /goose /usr/local/bin/goose

# The default target: compiled in this build.
FROM base AS runtime

COPY --from=cli-builder /goose /usr/local/bin/goose
