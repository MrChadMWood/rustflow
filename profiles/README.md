# Existing candidate profiles

Files in this directory configure the supplied development implementation and
its existing fixtures. They are not the release support matrix. The current
target uses capability-qualified SQLite locally, PostgreSQL for shared control,
and ordinary environments; see `docs/architecture/initial-release.md`.

`target_identity` is an opaque label inside the profile's content identity.
No admission reads it: storage is admitted by documented capabilities (see the
[storage runbook](../docs/runbooks/storage.md#storage-capabilities)). Its
current values remain only because every `profile_id`, and the checked-in
store fixtures that bind those ids, hash them.

Do not preserve exact host/filesystem/interpreter admission or original numeric
qualification campaigns solely because a candidate file names them. Replace
those policies and affected tests in the owning R32 task. Keep meaningful runtime
bounds, deadline semantics and reproducible measurements with declared scope.
