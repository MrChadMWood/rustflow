# Private ordered S3 → PostgreSQL fixture

This is a native-only check of the integrated Rust handoff. It does not select
the installed SQLite inbox or exercise a CLI, DB-host launcher, production S3
credentials, or a business destination adapter.

Obtain coordinator allocation before starting any services. Reuse the local
fixture conventions from `tools/test-native-postgres.sh --with-minio`, but
do not launch its full suite on the allocation. The focused check needs:

- `RUSTFLOW_TEST_POSTGRES`: disposable, empty source PostgreSQL database DSN
  on IPv4 loopback, with permission to initialize the native store and set
  the fixture's attempt deadline for the loss probe.
- `RUSTFLOW_TEST_ORDERED_DESTINATION`: a separate, disposable, empty
  PostgreSQL database DSN on IPv4 loopback. A fixture login owning only this
  database suffices. The test creates two fixture tables in this database;
  it uses a separate read-only session to verify the committed receipt and
  effect. A second PostgreSQL server is not required.
- `RUSTFLOW_TEST_MINIO`: exclusive disposable MinIO at `http://127.0.0.1:PORT`,
  with the existing `fixture-user` / `fixture-password` test credentials and
  no `native-fixture` bucket. The test creates the versioned bucket and object.
  `curl` with SigV4 support is required. No network pulls or external accounts.

With a private `CARGO_TARGET_DIR` in `/tmp/opencode` and test debug disabled,
build offline before starting services, then set the three inputs and run the
reported test executable directly:

```sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test --offline --locked -j1 -p flow-store-postgres --test s3_bundle_postgres --no-run
"$TEST_EXECUTABLE" --ignored --exact \
  ordered_capture::ordered_s3_handoff::private_ordered_s3_handoff_uses_original_version_and_does_not_redispatch
```

Both scenarios select the accepted original version after a same-key,
same-length overwrite. Each independently pinned operation appends exactly
one effect containing the original bytes and commits one receipt with it.
The successful scenario checks native acceptance. In the loss scenario the
fixture hides the immediate apply reply and lookup, expires the attempt, and
uses native recovery to create the hold. A passive lookup then verifies the
original committed receipt without accepting it. Inspection, redispatch of
the held invocation and dispatch via an alternate run do not append anything.
The older `strict_order_checks_scoped_confirmation_and_native_write_anchors`
fixture retains coverage of suffix/predecessor behavior with a SQLite inbox.

Retire the disposable databases, credentials and MinIO instance after the run.
Do not rerun against those databases or an existing bucket.
