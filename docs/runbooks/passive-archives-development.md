> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Export and inspect a passive development archive

Use the prepared native CLI and the unchanged source profile from the
[local candidate quickstart](local-candidate-quickstart.md). This is a scoped
development contribution; see the [format and claim limits](../formats/passive-archive-development.md).

Select the **workflow** command ID from the run response
`data.workflow.command.command_id`, not its enclosing source command ID. Export
can also select a known running workflow ID. Use new destination directories
outside the source workspace. The destination needs an already-private,
effective-owner 0700 parent or ancestor, without access/default ACLs, on the
selected filesystem. An ordinary private home directory can provide this anchor;
a direct output under a shared temporary directory cannot. The command does not
change parent permissions or create an anchor:

```sh
"$FLOW" archive export --workspace "$WORKSPACE" --workflow "$WORKFLOW_ID" \
  --profile "$PROFILE" --candidate-profile \
  --archive-budget development-20261116 --output "$EXPORT_DIR" --json
```

This creates `$EXPORT_DIR/archive.lfar`. Add `--include-outputs` for referenced
file payloads and `--include-source` only when source-byte capture is intended.
Missing selected content or a limit failure leaves no published archive. Existing
destinations refuse; they are never overwritten. Without `--archive-budget`, the
source's original archive caps apply (the checked-in 1 KiB candidates refuse this
logical metadata closure). No profile is edited or execution authority granted.

Copy the archive and source profile file to a separate directory. Neither the
original project/workspace nor Python is needed:

```sh
PATH=/nonexistent "$FLOW" archive inspect --input "$ARCHIVE" \
  --profile "$PROFILE" --candidate-profile \
  --archive-budget development-20261116 --json

PATH=/nonexistent "$FLOW" archive report --input "$ARCHIVE" \
  --profile "$PROFILE" --candidate-profile \
  --archive-budget development-20261116 --output "$REPORT_DIR" --json
```

The report is `$REPORT_DIR/report.html`, containing selected tasks, recorded
outcomes, recorded output slot presence and result identities, and a payload capture
inventory with inclusion or policy omission reasons, alongside exact passive
graph/record/capture data. An absent output slot is not an omitted payload; slots
not recorded at the cut are not invented. These identities and capture labels do
not establish authenticity or output correctness. Regenerate into another new
directory to compare identical report bytes. Inspection success does not change
a retained FAILED execution outcome. There is no import, activation or replay
command in this lane.

`INVALID_ARCHIVE_SEMANTICS` rejects contradictory portable identities or outcomes;
closed schema errors reject unknown required fields even in correctly sealed input.
`ARCHIVE_PRIVATE_ANCHOR_REQUIRED` refuses a destination without proven private
staging protection. `ARCHIVE_CLEANUP_INCOMPLETE` means private staging cleanup could
not safely finish. `ARCHIVE_PUBLICATION_UNCERTAIN` means publication occurred but
its follow-up failed; the complete output or a subsequent replacement is retained.
Inspect before retrying; public destinations are never rollback deletion targets.

Nested validation currently exceeds the original 100,000-work profile for the
retained two-task fixture. New native ordinary/CONTROL observations succeed with
the unchanged existing `builder-linux-dx008.json` (200,000 work units). These are
distinct matched-profile observations, not a repair of the original quota failure;
always supply the exact profile used by the source workspace.

`UNSUPPORTED_ARCHIVE_SCOPE` identifies a selection beyond the closed ordinary
subset. `RESOURCE_LIMIT` is a real admission failure, not permission to enlarge
source execution limits. `ARCHIVE_REFERENCE_UNAVAILABLE` or a domain-specific
reference error indicates missing required metadata; `ARTIFACT_UNAVAILABLE`
indicates missing selected bytes. `ARCHIVE_INCOMPLETE`, `ARCHIVE_INTEGRITY`,
`INVALID_ARCHIVE_PATH` and `UNSUPPORTED_FORMAT` refuse malformed input. Preserve
failed fixtures/evidence; do not repair them by resealing or silently dropping a
reference. Independent review and composed validation govern integration.
