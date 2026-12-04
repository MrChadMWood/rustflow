# Private ordered S3 → PostgreSQL destination

This native-only journey composes the exact versioned S3 handoff and trusted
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
inputs, not a production configuration or approval path. There is no
deployment-approved shared adapter/credential provisioning seam or installed
selector in this fixture, and observing a receipt does not itself confer
finality, release, or replay authority.
