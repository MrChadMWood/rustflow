#!/usr/bin/env bash
# Source-only native proof; not run by stock Cargo or wheel qualification.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
scratch=$(mktemp -d "${TMPDIR:-/tmp/opencode}/rf-definition-native.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_MANIFEST_DIR="$PWD/crates/flow-cli"
cargo test --offline --locked -j1 -p flow-cli --bin flow-local --no-run

# Link against the exact dependency builds Cargo selected for flow-local's
# tests. The private, fresh target cannot contain a different feature build.
deps="$CARGO_TARGET_DIR/debug/deps"
externs=()
for name in flow_core flow_frontends flow_model flow_runtime flow_store flow_store_postgres \
    postgres rustix serde serde_json tokio_postgres; do
    files=( "$deps/lib$name-"*.rlib )
    test "${#files[@]}" = 1
    test -f "${files[0]}"
    externs+=(--extern "$name=${files[0]}")
done
rustc --edition 2024 --test -D warnings -C debuginfo=0 -L "dependency=$deps" \
    "${externs[@]}" crates/flow-cli/tests/fixtures/definition_worker_provenance_harness.rs \
    -o "$scratch/provenance"
"$scratch/provenance" runner::definition_worker_provenance::exact_definition_worker_and_original_receipt \
    --exact --ignored --test-threads=1 | tee "$scratch/result"
grep -q '^test result: ok\. 1 passed;' "$scratch/result"
