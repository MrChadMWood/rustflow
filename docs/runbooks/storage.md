# Native metadata workspace — internal candidate

LF-T005 implements private initialization, one metadata owner, typed immutable
definition registration, and passive metadata snapshots. Workflow execution,
worker takeover, publication of task results and release qualification remain
separate tasks. This candidate is Linux x86_64 on the observed btrfs family;
other filesystem families reject rather than inheriting an untested guarantee.

## Commands

After the explicit dependency preparation documented in `docs/dependencies/`:

```sh
CARGO_HOME="$PWD/.cargo-home" cargo build --locked --offline -p flow-cli
target/debug/flow init --workspace "$PWD/target/demo-workspace" --profile profiles/candidates/storage-linux.json --candidate-profile --intent command:r128:11111111111111111111111111111111 --json
target/debug/flow inspect --workspace "$PWD/target/demo-workspace" --profile profiles/candidates/storage-linux.json --candidate-profile --json
```

The fixed intent above is for a disposable demonstration. Choose a fresh
command intent for a new request; retry the **same intent and semantic arguments**
after a lost reply. The init command-result ID equals that explicit intent.
The retained receipt describes its original commit; current generation/cut
comes from inspection. A different init intent cannot replace an existing
workspace. Changed arguments under the same intent are `INTENT_COLLISION`.

The workspace path's parent must exist. Only the last directory is created,
with mode 0700; existing workspace directories must have the same private mode
and current UID. Managed files are mode 0600, regular, singly linked and opened
without following links. No broad chmod, cleanup of an existing user tree or
parent-directory creation is implicit.

## Durable order and ownership

1. Check exact linked SQLite source, version and compile options against
   `contracts/sqlite-build.json` before creating a workspace or enabling WAL.
   Its bundled C digest matches the upstream 3.53.2 release containing the
   WAL-reset fix. A newer unreviewed version is not sufficient.
2. Acquire the private root and OS-held `owner.lock`; verify filesystem/capacity.
   Hold the content guard before opening a short metadata transaction.
3. Durably install `init-request.json`, containing the stable request binding and
   fresh workspace/incarnation/acceptance IDs. This is bootstrap intent, not
   permission to run tasks.
4. Create the private database and verify WAL, FULL synchronous, foreign keys,
   defensive mode, disabled views/triggers/extension loading, untrusted-schema
   policy and immediate bounded busy handling. Source mismatch never falls back
   to another engine or durability mode.
5. Commit schema, initial facts, profile/policy records, empty candidate, fresh
   GENESIS acceptance, original intent receipt and versioned projection together.
6. Install and sync the `lf/1` format descriptor, close SQLite, sync the directory,
   then return the receipt. A crash between database commit and descriptor
   publication can continue only the matching bootstrap intent.

Initialization uses the approved
[`genesis-candidate-null-context` correction](../decisions/genesis-candidate-null-context.md):
empty genesis has null workflow/environment context; ordinary candidates do not.

Mutating sessions advance their generation in a committed acquisition fact.
The nonserializable store owns the actual lock; an `OwnerStamp` is only an
expected-value assertion and cannot grant authority. Append operations check
the live lock identity, incarnation and generation, deduplicate intent/payload,
and atomically update immutable facts/records and derived indexes. Re-registering
equal content does not create another immutable record. Unequal same-ID bytes
are corruption, not last-writer-wins. Registration itself grants no execution or
publication permission.

The SQL implementation is a bounded D07 subset, not an import of unused future
tables or a migration. Intent receipts are canonical bounded blobs linked to
their committed fact sequence. Small current counters and version intervals
are derived indexes maintained with their facts; normal summary reads do not
count all historical records. A snapshot captures one cut, closes its metadata
transaction, retains its content guard, then reads versioned rows at that cut.
Digest-valid malformed projection/receipt data still reject structurally.

SQLite read-only connections may perform documented WAL/SHM bookkeeping inside
the selected private workspace. They have no authoritative metadata/schema
mutation API; ordinary standalone record/history file inspection remains
byte-preserving.

## Limits and failure handling

Transaction bodies use the profile byte/event bounds. WAL admission reserves a
conservative 64× transaction-body allowance before a mutation, with profiles
requiring twice that space. If a checkpoint cannot reclaim sufficient space
because of a long reader, the next mutation returns `RESOURCE_LIMIT`; it does
not disable FULL or erase sidecars. This reservation policy is exercised for
the present finite mutation set; later mutation kinds must requalify its bound.
The independent regression runs separate actual writer/checkpointer processes
and verifies every expected row plus SQLite integrity.

| Condition | Safe action |
|---|---|
| `WORKSPACE_BUSY` | Inspect through the read-only command or wait for the actual owner to exit. Never remove a lock by age/PID alone. |
| Missing owner/retention lock | Preserve the workspace and inventory the actual processes. The product does not recreate a missing lock in an initialized workspace. |
| Lost init/append reply | Query/retry the same intent. An operational error after commit is not proof that nothing committed. |
| `INCOMPLETE_WORKSPACE` | Retry only the original valid bootstrap intent where available; preserve unexplained files for investigation. |
| Unknown schema/header or changed journal mode | Stop. No implicit migration, reinitialization or journal-mode switch occurs. |
| Corrupt projection/receipt | Preserve facts and source bytes; current build rejects. General projection rebuild is LF-T054. |
| Space/WAL cap exhausted | Stop admission; close/resolve the relevant reader and restore capacity, then retry the original request. |

Never manually remove a live WAL/SHM file. Test cleanup waits/reaps its actual
child processes before removing only their temporary directories.

## Qualification boundary

The observed fault model is process death and local filesystem operations on
the actual development host. These results do not establish sudden-power-loss
durability, a supported target/default matrix, complete hostile-database CPU/RSS
containment, or the Linux cross-user permission witness. The latter remain
Q04/Q27, LF-T036/LF-T043 and the release gates.

Descriptor-relative application file operations retain no-follow checks.
SQLite's VFS rejects `/proc/self/fd` links under `SQLITE_OPEN_NOFOLLOW`; the
adapter therefore resolves the kernel descriptor link, reopens components
without following links, compares directory identity and keeps SQLite NOFOLLOW
enabled. Full concurrent VFS parent/file-substitution qualification remains
LF-T036; this slice does not claim a hostile same-user sandbox or complete race
qualification. Existing receipts remain source-bound and are not promoted to
whole-case PASS by the successful task slice.
