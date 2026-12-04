# Private ordered S3 → PostgreSQL destination

The native producer journey composes the exact versioned S3 handoff and trusted
PostgreSQL ordered reservation with a separate PostgreSQL destination. It does
not use a SQLite inbox, a stock CLI/SDK, a shared worker or launch service, or a
production adapter.

## Reproduce on an allocated local host

The private launcher expects a local Linux Docker socket, the **cached**
PostgreSQL 16.4 and MinIO `RELEASE.2024-08-17T01-24-54Z` image digests named in
the script (the latter includes `mc`), `socat`, `openssl` and SigV4-capable
`curl`. It uses `--pull=never`, a temporary internal network without published
ports, and ephemeral host loopback forwards. It allocates new roles,
incarnations and credentials on each run. There is no external access,
reusable fixture login, or need for an existing database or bucket.

Build offline in private scratch, then run the single live test executable:

```sh
scratch=$(mktemp -d /tmp/opencode/ordered-s3-build.XXXXXX)
export CARGO_TARGET_DIR="$scratch/target" CARGO_INCREMENTAL=0 \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
cargo test --offline --locked -j1 -p flow-store-postgres \
  --test s3_bundle_postgres --no-run --message-format=json >"$scratch/build.json"
test_executable=$(jq -r 'select(.reason=="compiler-artifact" and
  .target.name=="s3_bundle_postgres") | .executable' "$scratch/build.json")
bash crates/flow-store-postgres/tests/support/run-ordered-s3-handoff.sh "$test_executable"
```

The launcher removes its forwards, containers, volumes and network on exit.
The build scratch and caller's logs are independent. Do not substitute a shared
server, a preexisting bucket or shared credentials. The two databases use a
single disposable server; this is not an independent-host or crash/power-loss
qualification.

## What is checked

- The publisher uses its own S3 credential to put and verify the original
  version, commits the capture in the source database, then puts different
  same-length bytes at the same key. An unqualified publisher GET sees the
  newer object. The native source reopens the original retained artifact pin.
  The consumer's distinct read credential gets a provider refusal for PUT, and
  the first admitted dispatch in each scenario requests exactly the original
  key/version. The handoff pins the object version; the permission itself
  does not prevent unqualified GET on this MinIO release.
- An operator-provisioned destination database row binds a separately generated
  target incarnation to the target. The SQL writer can append but not revise
  effects or receipts; the independent observer has SELECT only. Both are
  denied source database connections and the source role cannot connect to
  the destination database. The effect containing the verified original bytes
  and the receipt commit in one synchronous transaction. The observer reads
  both, checks the requested operation and scope, and recomputes the receipt
  digest from the stored body, effect ID and selected-input binding. Duplicate
  append calls would add rows, not be hidden by deduplication.
- In the accepted scenario fresh native and destination sessions see the
  original native receipt, consumed input and exactly one committed destination
  effect/receipt. In the loss scenario the private adapter deliberately hides
  the immediate apply reply and first lookup **after** destination commit;
  fixture-only deadline expiry then lets native recovery create a hold. A
  fresh destination observer and native read-only session verify the original
  receipt without accepting/releasing the hold or reading S3.
- Metadata inspection makes no S3 or destination calls. Running the
  accepted/held invocation again, and the held declaration through an
  alternate run, spends no new attempt and does not apply, look up or verify
  anything at the destination. An explicit `run` can still prepare the pinned
  input before native reservation refuses. The cases use separate consumer
  scopes; the existing `strict_order_checks_scoped_confirmation_and_native_write_anchors`
  test covers successor/empty/predecessor behavior.

`OrderedS3Destination` and `DestinationLookup` are private Rust embedding
inputs, not a production configuration or approval path. The handoff still
has no installed delivery selector. Observing a receipt does not confer
release or replay authority.

## Installed resolve only

The owner supplies an absolute, symlink-free, owner-only JSON file (for example
mode `0600`, under a mode `0700` directory). Invoke the private packaged
binary directly, not `flow` or the SDK:

```sh
"$site_packages/flow_sdk/_bin/flow-local" __ordered_postgres_status resolve /absolute/private/profile.json
```

Profile version `1` requires all of the following:

| Field | Meaning |
| --- | --- |
| `source` | Object with `socket_dir`, `socket_owner_uid`, `port`, `database`, `reader_role`. The directory must be absolute and the socket and directory must belong to the named trusted UID. Supported directory/socket permissions are `0700`/`0700`, or `0750`/`0770` with identical group. |
| `namespace`, `incarnation` | The original active source deployment, not the current deployment by default. |
| `run`, `revision`, `task`, `definition` | The original invocation keys and definition digest. |
| `selection`, `destination_scope` | The exact retained canonical capture request as a JSON **string**, and its original scope digest, including target incarnation and processing generation. One explicit materialization ID is required. |
| `order` | `{"kind":"initial","first":PIN}` or `{"kind":"after","prior":PIN,"first":PIN}`; `PIN` is `{"revision":N,"commit":"KEY"}`. `first` identifies the selected batch, not the origin of a suffix. No completed-empty origin. |
| `writes` | The full declared set, using `{"kind":"resource","resource":"KEY"}`, `{"kind":"asset","asset":"KEY"}`, or `{"kind":"asset_partition","asset":"KEY","partition":"KEY"}`. No missing, empty, duplicate or inferred scope. |

The deployment owner must provide a dedicated, non-owner PostgreSQL login
with peer authentication, exact source-only SELECT grants and no membership,
write or DDL authority. The command checks local socket custody and effective
role capabilities; it cannot configure HBA, roles or grants. Unknown fields,
missing pins, non-private paths, TCP/DSN selectors and credential defaults are
not accepted. The connector uses no network, password, service file, `PG*`
default or ordinary `RUSTFLOW_POSTGRES_DSN` fallback.

A successful read exits zero and returns version-1 JSON: `status:"accepted"`
with the original native `receipt`, or `status:"held"` with the original
`hold` fence, reservation generation, reason and full writes. Both have
`launch_permitted:false`. Held means *native write exclusion remains
unresolved*; it does not say whether the destination committed or stopped.
No matching terminal evidence, a changed pin, or an unreadable source
returns a fixed diagnostic with no partial result. The profile is capped at
160 KiB. SQL lock and statement
timeouts and a 12-second one-shot limit bound the read, with no retry.
No artifact/S3 or destination reads occur. There is no admission, worker,
repeat, release, observe or production activation route.

### Installed fixture

Use the **unmodified producer test** built offline from
`3cf9717e5e0c6c9089dfb1ed68b0c226d5528b32` by the command above in a separate
source cut. Build the consumer wheel from the clean consumer checkout with
`python3 -B tools/build_local_preview.py --offline --jobs 1 --out-dir OUT`,
then install that wheel (with no index or dependencies) in a fresh venv
outside the checkout. Run as a non-root user with local Docker and
`libseccomp.so.2` available:

```sh
bash crates/flow-store-postgres/tests/support/run-ordered-s3-handoff.sh \
  "$producer_test_executable" "$venv/bin/python" "$(git rev-parse HEAD)"
```

The extension independently provisions the source-only role and extracts the
expected native fence/receipt/hold from the verified producer rows. Before
the installed command runs it removes MinIO, removes both forwards and the
PostgreSQL bridge attachment and disables destination connections. A
self-tested seccomp filter makes any non-Unix socket creation fatal in each
native subprocess. It compares both complete logical
source/destination data and sequence dumps before and after and audits the
reader's SQL transaction boundary. Positive cases use the initial singleton;
negative cases include a retained but unstarted alternate, changed
deployment/definition/invocation/recipe/full writes, wrong or privileged roles,
non-private configuration, password fallback, a stalled Unix startup, and
unsupported actions.
This is a disposable same-kernel status fixture, not public dispatch,
independent-host recovery, or new destination qualification.
