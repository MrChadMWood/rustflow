# Build the wheels in a container

For people without a Linux build host. `Dockerfile` builds the `rflow` wheels
and the `rflow-ui` wheel from a clean, committed source checkout with
`tools/build_local_preview.py`, then collects them with
`tools/release_assets.py`. You need Docker and a clone of the repository.
With BuildKit (Docker's default builder, through the `buildx` component):

```sh
git clone https://github.com/MrChadMWood/rustflow.git
cd rustflow
docker build -f packaging/container/Dockerfile --build-arg JOBS=4 \
    --output type=local,dest=wheels .
```

Without BuildKit, build the `build` stage as an image and copy the files out
of it, then remove it:

```sh
docker build -f packaging/container/Dockerfile --target build --build-arg JOBS=4 \
    -t rflow-wheels .
container=$(docker create rflow-wheels true)
docker cp "$container:/out" wheels
docker rm "$container"
docker rmi rflow-wheels
```

Run it from the root of the clone. A linked Git worktree does not work (its
`.git` is a file pointing outside the build context); clone it instead. The
checkout must be clean, as for any build.

The output directory `wheels/` holds:

- `build/<arch>/`: what the builder wrote for each platform (the wheel, the
  `rflow-ui` wheel, the source archive and `flow-local.debug`);
- `release/`: the `rflow` wheel of each platform, the one `rflow-ui` wheel,
  the source archive, each platform's engine debug file,
  `release-manifest.json` (the source commit, version and per-file SHA-256) and
  `SHA256SUMS`.

Which wheels it builds depends on the Docker host's architecture, not on
`--platform`:

| Docker host | Wheels |
| --- | --- |
| x86-64 | `manylinux_2_28_x86_64` and, cross-linked, `manylinux_2_28_aarch64` |
| ARM64, including Docker Desktop on Apple silicon | `manylinux_2_28_aarch64`, built natively |

On an ARM64 host `release/` has only the ARM64 wheel, and its manifest lists
x86-64 under `missing_platforms`. Every wheel links against glibc 2.28,
whatever the image's glibc is.

Build arguments:

- `JOBS` (default 4): parallel compile jobs.
- `RELEASE=1`: build the versioned release (`X.Y.Z-alpha.N` in Cargo becomes
  `X.Y.ZaN`) instead of a development version named after the commit.
- `PYTHON_IMAGE` (default `python:3.14-slim-trixie`): the base image. Any
  Debian-based CPython 3.11 to 3.14 image works.

## Network use

The `toolchain` stage downloads the Rust toolchain pinned in
`rust-toolchain.toml`, cargo-zigbuild and zig. The `sources` stage copies the
checkout and runs `cargo fetch --locked`. The build stage runs the builder
with `--offline`, so Cargo uses only those fetched dependencies. Docker caches
the toolchain stage, so a rebuild of a new commit downloads only the Cargo
dependencies.

Install the result as described in [install](../../docs/get-started/install.md),
pointing `--find-links` at `wheels/release`.
