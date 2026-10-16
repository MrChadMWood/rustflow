# Bootstrap development inputs

Authorization: [dependency-preparation](../decisions/dependency-preparation.md).
Scope: LF-T001 development validation and LF-T002 preparation, not runtime or
distribution qualification.

The installed Rust 1.98.1 toolchain is pinned in `rust-toolchain.toml`; actual
compiler source is `48a229ceaefd4985c50990b14116b6d856af0985` and Cargo source
is `797e8a9bca276c1c9f9f738d2a20f484fa4eea9d`. The bootstrap xtask uses only
the standard library, has no Cargo third-party dependencies/build scripts and
is not distributed. Its generated lockfile contains its real local package.
Rust runtime and release-toolchain provenance remain subject to LF-T002/Q31.

The system CPython 3.14.7 lacks pip/jsonschema. The installed uv CLI 0.12.17
resolved the explicitly requested development schema suite from public PyPI.
`uv venv --no-python-downloads --python python3 .venv-dev` selected the already
available CPython **3.13.15** (not system `python3`'s 3.14.7); no interpreter was
downloaded. Reproduction should select `.venv-dev/bin/python` explicitly.

| Development package | Resolved version | PyPI license | Version-specific PyPI advisories |
|---|---|---|---|
| attrs | 26.1.0 | MIT | empty on 2026-10-16 |
| jsonschema | 4.26.0 | MIT | empty on 2026-10-16 |
| jsonschema-specifications | 2025.9.1 | MIT | empty on 2026-10-16 |
| referencing | 0.37.0 | MIT | empty on 2026-10-16 |
| rpds-py | 2026.9.1 | MIT | empty on 2026-10-16 |

These fields were inspected via `https://pypi.org/pypi/NAME/VERSION/json` before
installation. Empty advisory responses mean no entries reported by this source,
not universal security clearance. Exact artifact hashes are in
`tools/requirements-dev.lock`. Only prebuilt wheels were admitted with
`--only-binary :all: --require-hashes`; no package build script ran. rpds-py
contains a native extension; this is development-only, not evidence of a
memory-safe runtime dependency graph. Installed packages retain their notices.

Preparation commands actually run, with cache/environment confined to the repo:

```sh
UV_CACHE_DIR="$PWD/.cache/uv" uv pip compile --index-url https://pypi.org/simple --generate-hashes tools/requirements-dev.in -o tools/requirements-dev.lock
UV_CACHE_DIR="$PWD/.cache/uv" uv venv --no-python-downloads --python python3 .venv-dev
UV_CACHE_DIR="$PWD/.cache/uv" uv pip sync --python .venv-dev/bin/python --index-url https://pypi.org/simple --only-binary :all: --require-hashes tools/requirements-dev.lock
.venv-dev/bin/python -B tools/project.py test-baseline
```

Offline repeat after preparation can use `uv pip sync --offline` with the same
lock/environment and repository cache. Runtime prepared Python support will be
implemented independently of uv in LF-T008/LF-T049.
