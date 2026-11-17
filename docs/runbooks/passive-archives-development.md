# Export and inspect a passive development archive

Use the prepared native CLI and the unchanged source profile from the
[local candidate quickstart](local-candidate-quickstart.md). This is a scoped
development contribution; see the [format and claim limits](../formats/passive-archive-development.md).

Select the **workflow** command ID from the run response
`data.workflow.command.command_id`, not its enclosing source command ID. Export
can also select a known running workflow ID. Use new destination directories
outside the source workspace:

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
outcomes and exact passive graph/record/capture data. Regenerate into another new
directory to compare identical report bytes. Inspection success does not change
a retained FAILED execution outcome. There is no import, activation or replay
command in this lane.

`INVALID_ARCHIVE_SEMANTICS` rejects contradictory portable identities or outcomes;
closed schema errors reject unknown required fields even in correctly sealed input.
`ARCHIVE_CLEANUP_INCOMPLETE` means owned staging cleanup could not fully finish,
for example because a colliding final name or substituted directory was preserved.
Inspect the destination manually rather than deleting another process's data.

`UNSUPPORTED_ARCHIVE_SCOPE` identifies a selection beyond the closed ordinary
subset. `RESOURCE_LIMIT` is a real admission failure, not permission to enlarge
source execution limits. `ARCHIVE_REFERENCE_UNAVAILABLE` or a domain-specific
reference error indicates missing required metadata; `ARTIFACT_UNAVAILABLE`
indicates missing selected bytes. `ARCHIVE_INCOMPLETE`, `ARCHIVE_INTEGRITY`,
`INVALID_ARCHIVE_PATH` and `UNSUPPORTED_FORMAT` refuse malformed input. Preserve
failed fixtures/evidence; do not repair them by resealing or silently dropping a
reference. Independent review and composed validation govern integration.
