# Stock SQLite mapped admission, hold and fixed result

Fresh stock Linux SQLite format 79 includes the bounded S11/S15 native mapped
lifecycle and [ordinary cooperative deferral](ordinary-sqlite-deferral.md).
Both writable and read-only attachment check the exact format and catalog.
Formats 73–75 and 78 are historical and refused without migration. Private
freshness 76 and sensor 77 retain their own unchanged DDL.

## Owner ingress

`flow_store::native_task::mapped_admission::OwnerMappedInput` is an in-process
Rust API for the trusted deployment owner. The owner supplies the active
deployment identity, stable operation key, independently configured write set
and a digest independently obtained from a checked loader handoff. The owner
must verify the accepted origin, selected port and partition, source and
loader/interpreter pins before approving that digest. The digest of an offered
document or a value copied from the native admission row is not independent
approval. The store's checks pin exact bytes; they do not check a workspace
or observe an interpreter.

The owner may admit the checked input, inspect that exact operation, or run
one fixed projection of its selected canonical text. The projection uses a
fresh native worker incarnation owned by the in-process adapter and returns
the first 48 bits of the selected value's SHA-256 as a managed integer. It
does not dispatch an authored callable or perform destination I/O. There is
no installed CLI or SDK mapped selector, PostgreSQL mapped route, or general
mapped worker protocol. The descriptor-bound producer/loader and child
transport remain fixture tooling.

## Native lifecycle

- **Admission:** In the native immediate transaction, check active deployment,
  the exact immutable `mapped_admission` operation binding (16 KiB canonical
  handoff cap), and the derived invocation and scope. Exact replay returns the
  existing ID without resetting it. Changed input under the original operation
  conflicts. New admission also checks queued declarations and unreleased
  overlapping reservations. Its epoch-zero invocation is origin-guarded and
  excluded from ordinary submission, discovery and claim.
- **Claim and hold:** At the shared attempt-insert seam, rejoin the exact
  binding, write declaration and selected worker. Ordinary placement and
  unreleased-reservation checks apply. Claim commits a single epoch-one attempt
  and reservation. Lease expiry holds that same attempt and keeps the
  reservation. There is no replacement, generic cancellation, assessed release,
  restore or activation for mapped work. The original operation read is passive.
- **Acceptance:** The private authority at `complete_with` rechecks the exact
  command and bundle, binding, worker, first attempt, live fence and reservation
  generation. The transaction writes the ordinary receipt, bundle and outbox
  event, releases that reservation and transitions the invocation to accepted.
  Reopen validates all of that evidence, including the result derived from the
  selected value pin and the commit key bound to the original fence and input.
  After a lost commit acknowledgement only the original receipt can be read
  back. Generic completion, substituted results and completion after hold fail.

Both paths use the same stock SQLite binary and schema. The authored
`flow run` preview database still owns one ordinary DAG; a mapped operation
uses a separate database rather than mixing into that graph.

## Focused validation

Set `RF_MAPPED_ORIGIN_PYTHON` and `RF_MAPPED_ORIGIN_WRONG_PYTHON` to reviewed
absolute CPython paths with distinct ABIs. Recheck after closing the stock
admission database so the claim controls use an independent loader readback.

```sh
set -eu
scratch=$(mktemp -d /tmp/opencode/r32-mapped-claim.XXXXXX)
export RF_MAPPED_ORIGIN_FIXTURE="$scratch/workspace"
export RF_MAPPED_ORIGIN_CHECKED_INPUT="$scratch/admission.json"
export RF_MAPPED_ORIGIN_REVALIDATED_INPUT="$scratch/revalidated.json"
export RF_MAPPED_ORIGIN_CLAIM_DATABASE="$scratch/claim79.sqlite"
export RF_MAPPED_RESULT_DATABASE="$scratch/result79.sqlite"
cargo test --offline --locked -p flow-store --lib \
  sparse_port_planner_exports_native_origin_fixture -- --ignored
cargo test --offline --locked -p flow-cli --bin flow-local \
  mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored
cargo test --offline --locked -p flow-store --lib mapped_claim_persist_stock -- --ignored
RF_MAPPED_ORIGIN_CHECKED_INPUT="$RF_MAPPED_ORIGIN_REVALIDATED_INPUT" \
  cargo test --offline --locked -p flow-cli --bin flow-local \
    mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored
cargo test --offline --locked -p flow-store --lib mapped_admission -- \
  --include-ignored --skip mapped_claim_persist_stock --test-threads=1
cargo test --offline --locked -p flow-store \
  --test ordinary_deferral --test ordinary_deferral_boundary
```

The fixture transport exercises one-shot child delivery with the original
fence. Missing or truncated replies cannot produce completion proof or a
second send. The original lease ends in a hold with overlap still excluded.
The historical format tests can consume retained 73, 74 and 75 databases via
`RF_MAPPED_FORMAT_73_DATABASE`, `RF_MAPPED_FORMAT_74_DATABASE` and
`RF_MAPPED_FORMAT_75_DATABASE` respectively.
