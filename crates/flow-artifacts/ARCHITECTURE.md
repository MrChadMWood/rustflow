# flow-artifacts

Content-addressed bytes behind one trait. The crate serves every large thing
the engine names but does not hold: output values above the inline threshold
and source bundles. It depends on `flow-store-api` for the reference type and
on `flow-engine` for the envelope type; it knows no control store, so every
store works with every backend (SQLite with S3, PostgreSQL with a local
directory, and so on).

## The trait

```rust
pub trait ArtifactStore: Debug + Send + Sync {
    fn identity(&self) -> &str;
    fn put(&self, digest: &str, size: u64, source: &mut dyn Read) -> Result<ArtifactRef>;
    fn read(&self, artifact: &ArtifactRef, sink: &mut dyn Write) -> Result<()>;
    fn probe(&self, artifact: &ArtifactRef) -> Result<()>;
    fn list(&self, after: Option<&str>, limit: u32) -> Result<Vec<StoredObject>>;
    fn delete(&self, digest: &str) -> Result<()>;
    // provided: put_bytes, get, verify
}
```

- `identity` is a valid key recorded in every `output` row placed in the
  store and registered by every worker that can read it (capability key
  `artifact_stores`). Guard 8 dispatches an external input only to a worker
  that registered its store.
- `put` returns only once the bytes are durable and are exactly the bytes the
  digest names. It is idempotent and needs no coordination: the key is the
  content.
- `read` verifies size and digest of what it returns. `Missing` and `Corrupt`
  are authoritative answers about the object; `Unreachable` and `Denied`
  prove nothing about it.
- `list` pages the store's objects in digest order after `after`, at most
  `limit` (1..=`MAX_LIST`, 1000): digest, size and the store's own last
  write time. Keys that are not objects of this layout are skipped. Only
  the orphan sweep lists.
- `delete` removes one object; deleting an absent object succeeds. Only the
  orphan sweep deletes, after the engine recorded the decision.

`ArtifactRef { store, digest, size }` is the whole reference. It carries no
path, endpoint, credential or version.

## Stores

| Store | Layout | Durability of `put` |
| --- | --- | --- |
| `LocalCas` | `<root>/sha256/<aa>/<62 hex>`, identity in `<root>/store-id` | temp file, `fsync`, verify, atomic rename, directory `fsync`; `list` reads the shard directories, `delete` unlinks and `fsync`s the directory |
| `S3Store` | `<prefix>/sha256/<aa>/<62 hex>` in one bucket | bytes verified before sending, signed payload hash, `HEAD` after the `PUT`; `list` is `ListObjectsV2` with `start-after`, `delete` a `DELETE` |
| `MemoryArtifacts` | in process | test double with injectable loss, damage, outage and write faults |

`S3Store` also places named objects for the lineage and history
destinations (`put_once`, `get_named`, `located`): a conditional `PUT` with
`If-None-Match: *` that never replaces an object (on `412` the object there
is read and compared; on `501` the name was read absent first), every
written object read back, and a read bounded by its expected size where
only `NoSuchKey` is absent. `list_named` lists the objects under the
prefix (`ListObjectsV2`, with their sizes) for the lineage imports. `S3Keys` reads an access key pair from an
owner-private JSON file.

`Stores` is the set one process can read; it publishes to the first.
`Stores::configured(artifact_root, object_store)` accepts a directory, an S3
configuration file, or both.
`Stores::check()` is the engine's `ArtifactCheck`: linked-run binding and
restore validation accept an external output only when its store reads the
whole object back with the recorded size and digest. A store this process
did not register, or cannot reach, confirms nothing.

## Publication order

1. The worker encodes a value once.
2. `place` keeps a value of at most `Limits::inline_bytes` inline; a larger
   one is `put` and the output carries only the reference.
3. The completion transaction commits the `output` row.

A crash or lost commit after step 2 leaves an orphan: bytes no row names.
Nothing reads a store except through a committed row, so an orphan is never
an output. A retained envelope is completed again as it is; a replay never
encodes or writes a value a second time. Orphans are removed by the
`artifacts.sweep` maintenance job (see `flow_engine::values`), only while
`retention.orphans.sweep` is set and never before the grace.

Bytes that disappear after the commit are a recorded condition, not a retry:
the worker verifies every external input before task code runs and, on
`Missing` or `Corrupt`, calls `Engine::return_unavailable`. See guard 8 in
`flow-engine`.

## Bundles

`fetch_cached(store, artifact, cache_dir)` returns a verified local file for
a digest, fetched at most once and re-verified on every use.

## Tests

`conformance` (feature) holds the publication fault cases (`cases`, generic
over the engine conformance `Backend`), one end-to-end `journey` for any
backend and any store, and `store_contract` for any store. They run on the
memory, SQLite and PostgreSQL control stores and on the memory, local and S3
artifact stores. The S3 tests read `RUSTFLOW_TEST_S3`, the path of an
owner-private store configuration file.
