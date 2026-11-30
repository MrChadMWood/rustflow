# Native SQLite metadata restore

For a controlled relocation, quiesce the source deployment and ensure it will
not be reactivated. `SqliteTaskStore::deactivate` fences new native writes to
that file, but does not stop task bodies or external requests. Exclude surviving
writers at external destinations before allowing work that could overlap them.

On Linux, `restore_inactive(source, destination)` requires an inactive source
and a fresh destination in an operator-controlled directory on persistent local
storage. It reads a SQLite snapshot, validates database and foreign-key
integrity plus native epoch, attempt, receipt, and outbox relationships, and
publishes the inactive copy without replacing any existing file. It does not
copy artifact contents or establish that external input references are reachable.
If publication succeeds but the final filesystem operation reports an error,
inspect the destination before retrying; the API will never overwrite it.

Inspect before calling `activate_restored`. The activation transaction records
a fresh incarnation and retains historical registrations, attempts, epochs,
holds and receipts. Previously dispatched unresolved tasks (including retry-safe
ones) are held; never-dispatched tasks can still be claimed. Reopen and register
workers under the new incarnation. Already-open old handles cannot write and old
workers cannot present historical permits as new authority. Exact replay of an
already accepted completion remains a read of immutable history.

Assessed-release receipts and protected keys survive the copy. Validation checks
the historical hold, reservation, release authority and shared reservation/release
generation high-water mark; a reservation must be released by either successful
acceptance or a valid assessed release, not both. Activation preserves these
decisions and their order, but does not allow an old-incarnation assessed-release
request to replay or mutate against the new authority.

This is a native coordination metadata slice, not a complete disaster recovery
tool. An older snapshot cannot reconstruct decisions after its cut. The restore
does not fence another copy or approve effectful retry. Do not activate two
copies of the same authority. Power-loss testing and payload/artifact-aware
restore are outside this fixture.
