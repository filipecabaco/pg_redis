# CI's `test` job in a container: `cargo pgrx test` against a pgrx-built,
# assertion-enabled PostgreSQL, for a machine whose own pgrx toolchain cannot
# build (a macOS SDK update breaks bindgen until `cargo pgrx init` is redone).
#
#   mise run test-pg-docker            # pg17
#   PG=16 mise run test-pg-docker
#
# The source is mounted, not copied; the cargo registry, target directory and
# the PostgreSQL build live in volumes, so only the first run compiles
# PostgreSQL.
FROM rust:1-bookworm

ARG CARGO_PGRX_VERSION=0.18.0

RUN apt-get update -qq \
 && apt-get install -y --no-install-recommends \
      build-essential libssl-dev pkg-config libreadline-dev zlib1g-dev \
      clang libclang-dev bison flex \
 && rm -rf /var/lib/apt/lists/* \
 && rustup component add clippy rustfmt

# PostgreSQL refuses to run as root, and `cargo pgrx test` runs it.
RUN useradd -m -u 1000 tester
USER tester
ENV USER=tester \
    CARGO_HOME=/home/tester/.cargo \
    PATH=/home/tester/.cargo/bin:/usr/local/cargo/bin:$PATH \
    CARGO_TARGET_DIR=/home/tester/target
RUN mkdir -p /home/tester/.cargo /home/tester/.pgrx /home/tester/target \
 && cargo install cargo-pgrx --version "=${CARGO_PGRX_VERSION}" --locked

WORKDIR /src
COPY --chown=tester docker/test/run.sh /usr/local/bin/pgrx-test
ENTRYPOINT ["pgrx-test"]
