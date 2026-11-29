# Prepare development dependencies

Use the toolchain in `rust-toolchain.toml` and locked Cargo graph for this source
checkout. Build/test caches may live outside it through normal `CARGO_HOME` and
`CARGO_TARGET_DIR` settings. `--offline` uses already provisioned inputs; it does
not establish that they exist.

The contract/handoff commands need Python's standard library. The broader Python
suite has dependencies in `tools/requirements-dev.lock`; optional contributor
groups in `pyproject.toml`/`uv.lock` provide documentation, retrieval and quality
tools. Keep these environments separate from product task execution. Their
current version pins are contributor choices, not the exact-host/custom-Python
admission policy being removed from the product.

Some historical fixtures still need earlier candidate inputs. Use them only when
reproducing that source behavior. They are not mandatory initial-release reader,
profile or migration qualification. Retarget their relevant safety controls when
the owning R32 feature changes. See [build and test](../development/build-and-test.md)
and [optional public docs](../development/public-docs.md).
