# Build the rflow wheels from a source checkout in a container.
#
#   docker build -f packaging/container/Dockerfile --output type=local,dest=wheels .
#
# (--output needs BuildKit; without it, see packaging/container/README.md.)
# Run it from the root of a clean clone (not a linked worktree: the build needs
# the .git directory). On an x86-64 Docker host it writes the x86-64 and ARM64
# wheels; on an ARM64 Docker host (including Docker Desktop on Apple silicon) it
# writes the ARM64 wheel. See packaging/container/README.md.

ARG PYTHON_IMAGE=python:3.14-slim-trixie

# The pinned Rust toolchain, cargo-zigbuild and zig. Needs the network once.
FROM ${PYTHON_IMAGE} AS toolchain
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gcc git libc6-dev \
 && rm -rf /var/lib/apt/lists/*
ENV RUSTUP_HOME=/opt/rustup CARGO_HOME=/opt/cargo PATH=/opt/cargo/bin:$PATH
COPY rust-toolchain.toml /tmp/rust-toolchain.toml
# The channel and components rust-toolchain.toml names, plus llvm-tools (the
# packaging objcopy) and both wheel targets' standard libraries, so nothing is
# installed implicitly later, when the build runs offline. rust-src makes the
# standard library's panic locations the builder's remapped ones, as on a
# contributor host that has it, so both build the same engine bytes.
RUN channel=$(sed -n 's/^channel = "\(.*\)"$/\1/p' /tmp/rust-toolchain.toml) \
 && test -n "$channel" \
 && curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --no-modify-path --profile minimal --default-toolchain "$channel" \
        --component clippy,rustfmt,llvm-tools,rust-src \
        --target x86_64-unknown-linux-gnu,aarch64-unknown-linux-gnu \
 && rm /tmp/rust-toolchain.toml
RUN python3 -m venv /opt/zigbuild \
 && /opt/zigbuild/bin/pip install --no-cache-dir cargo-zigbuild==0.25.1 ziglang==0.17.1 \
 && ln -s /opt/zigbuild/bin/cargo-zigbuild /opt/zigbuild/bin/python-zig /usr/local/bin/

# The source and its locked Cargo dependencies: the only stage after the
# toolchain that uses the network.
FROM toolchain AS sources
COPY . /src
WORKDIR /src
RUN test -d .git || { echo "rflow: build from a clone with a .git directory, not a linked worktree" >&2; exit 1; } \
 && git config --global --add safe.directory /src \
 && cargo fetch --locked

# The build itself: --offline, so Cargo uses only the dependencies fetched above.
FROM sources AS build
ARG JOBS=4
ARG RELEASE=
RUN set -e; \
    arches=$(python3 -B -c 'import sys; sys.path.insert(0, "tools"); import build_local_preview as b; print(*b.BUILD_HOSTS[b.build_host()])'); \
    for arch in $arches; do \
        python3 -B tools/build_local_preview.py --offline --jobs "$JOBS" --arch "$arch" \
            ${RELEASE:+--release} --out-dir "/out/build/$arch"; \
    done; \
    partial=; [ "$arches" = "x86_64 aarch64" ] || partial=--allow-partial; \
    python3 -B tools/release_assets.py /out/build/* $partial --out-dir /out/release

# What --output writes: build/<arch>/ (the builder's outputs) and release/
# (the wheels, debug files, release-manifest.json and SHA256SUMS). The build
# stage holds the same files under /out.
FROM scratch AS wheels
COPY --from=build /out/ /
