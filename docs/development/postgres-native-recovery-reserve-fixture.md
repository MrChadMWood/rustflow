# Native receipt replay under disposable PostgreSQL saturation

Offline preflight (from the assigned fixture checkout; no service or network):

```sh
python3 -B -m tools.tests.native_recovery_reserve
python3 -B -m unittest tools.tests.test_native_recovery_reserve tools.tests.test_recovery_reserve_fixture
```

This opt-in slice reuses the installed producer and native test caller. It
does not import a database dump, invent a `pin` row, pass a producer envelope
to recovery, or relaunch any attempt. The existing `replacement_provision`
initializes the native tables and inventory; `provision_installed_shared_worker_plan`
seeds the exact plan/registration. Run the installed producer **before**
saturation so the original peer publisher can record its canonical prepared
completion and the original worker can accept the versioned JSON return.
Retain the one accepted receipt and matching pin in `fenced_0`; reap the producer
and remove its attempt directory. Recovery receives only the original
deployment and commit, trusted fixture TLS endpoint, and expected task/version
for test assertions. No external artifact read or SDK operation is needed
for this part.

`replacement_receipt_caller` under mapped UID/GID 32 uses the existing
`FixtureTls`: verified `db.fixture.invalid` with the fixture CA, SCRAM channel
binding on the isolated loopback, `rf_discovery` for `inventory::reopen`,
and `rf_oracle` for `Acceptance::attach_tls` and `PreparedOrdinary::replay`.
Each case spends its own durable two-start fixture assignment (one
`StartupAllowance` per endpoint); no peer directory FD, producer/owner
password, task/provider socket or path is inherited. In the reserve variant
the input-free producer has zero discovery/replay starts and is not given
either recovery password. Both native roles retain their existing database
privileges, with `pg_use_reserved_connections` added only in this disposable
cluster. No control or admin credential is supplied to recovery.

The existing socket-only Docker allocation keeps
`max_connections=6`, `reserved_connections=3`, and
`superuser_reserved_connections=1`; the TLS relay is loopback within its
isolated network namespaces. After production, a separate peer-owner setup
validates the live settings and adds its disposable probe roles. The harness
uses one setup start, two distinct held ordinary backends, one held control
backend, and two starts for the separate overflow login (preflight and
required reserve denial). Ordinary and control must still answer with their
original backend identities after both native cases. The two remaining
non-admin reserved slots accommodate discovery and oracle starts, including
overlap between their retire/start boundaries; no privileged admin is held
during the measurement. This is not a role-specific PostgreSQL partition
and it does not repeat the synthetic probe's six simultaneously held sessions.

The positive native test requires the exact retained receipt report. The
second one-shot assignment passes only an intentionally wrong **expected**
version. It must exit at the existing caller's precise pin-version assertion,
not on an unrelated timeout, auth error or missing pin. This is a fixture
oracle, not a new production replay refusal API. Neither outcome permits
repetition, another provider exchange, or a capacity refund based on a
missing session.

## Coordinator-only live command

Use the exact reviewed fixture commit as `RF_M201_SOURCE` in the
[installed successor build and artifact preflight](provider-deadline.md).
Prepare independently approved SDK, worker and publication-owner inputs in a
fresh allocation as described there. In addition, put a provisioned stock
`psql` with TLS/SCRAM channel binding (and stock `stdbuf`) on `PATH`; the
offline worker environment does not provide `psql`. This is a client input,
not another service or a new runtime dependency. With the documented
installed-fixture environment set, run only the following ignored test:

```sh
RF_M201_NATIVE_RECOVERY_RESERVE=1 \
  cargo test --offline --locked -p flow-cli --features remote-pg-inventory-test \
  -j2 --bin flow-local -- --ignored --exact \
  runner::object_io::provider::attempt_fenced_fixture::installed_shared_worker_postgres --nocapture
```

The opt-in variant stops after the producer and recovery cases, without the
normal consumer run. Keep the producer/issuer, TLS/HTTPS and teardown
requirements of the owning fixture. Confirm that the disposable allocation
was retired and retain its output; local process exit does not refund native
starts. The offline checks exercise argument and scheduling contracts only.
No native saturation result or release qualification transfers from either
of the predecessor cuts.
