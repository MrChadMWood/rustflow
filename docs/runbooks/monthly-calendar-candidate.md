> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Run a native monthly input window

This is an explicit LF-T028 candidate capability, not default activation or a
qualified support profile. Start with the prepared offline interpreter and
candidate profile described in [the local quickstart](local-candidate-quickstart.md).
No new service, scheduler, timezone package or vendor SDK is required.

1. Initialize a **new** workspace with `rflow init --monthly-calendar-windows
   --workspace WORKSPACE --profile PROFILE --candidate-profile --intent COMMAND_ID
   --json`. Do not amend an existing workspace's header. Keep its old reader and
   original data; in-place conversion is not implemented.
2. Through `rflow asset seal` / `rflow asset register`, register the finite source
   and target `partition_space` records, their `partition_time_axis` bindings, and
   the explicit source-to-target `partition_mapping`. The bindings contain exact
   lowercase `tzif_hex` bytes and canonical signed `start_utc` / `end_utc` strings.
   Choose a horizon proving the whole requested civil month, not just its anchor.
   Retain the original timezone dataset name/version alongside the exact input
   bytes; native identity is the exact dataset bytes and calendar contract, not
   the host's timezone installation. Spaces are sparse; a window does not invent
   missing members or imply a complete hourly grid.
3. Author ordinary prepared Python, for example:

   ```python
   from rflow import RequiredInputWindow, task

   required = RequiredInputWindow(
       input_names=('first', 'second'),
       axis_binding_id=SOURCE_TIME_BINDING,
       grain='MONTH',
       anchor_local_seconds='1710460800',  # March 15, 2024 civil midnight
       preceding_grains='0',
   )

   @task(input_windows={'month': required})
   def monthly_total(first, second):
       return first + second
   ```

   Bind the inputs with the ordinary `.mapped(MAPPING_ID)` output handles and
   use declared per-task partition assignments. The selected producer coordinates
   must cover exactly the registered sparse window set. Prepared YAML uses the
   same `input_windows` shape shown in [the format contract](../formats/monthly-calendar-windows.md).
   Preparation captures sources; native code, not Python datetime/zoneinfo,
   interprets timezone offsets and grants execution permission.
4. Run through the normal `rflow run PREPARED_PROJECT --prepared-project
   --task-partitions ASSIGNMENTS.json --partition-space TARGET_SPACE
   --partition-index 0 --partition-time-axis TARGET_TIME_BINDING ...` command,
   retaining the normal workspace/profile/interpreter/trust/intent arguments.
   It uses the common Plan and worker partition context. Month selection does
   not bypass trust, environment locks, SOURCE capture, validation or acceptance.
   Public saved-plan authoring does not currently accept these partition flags;
   this run path is not a claim of a new public saved-plan authoring form.
5. Retain the SOURCE receipt and its native workflow ID. `rflow asset
   monthly-windows QUERY.json --workspace WORKSPACE --profile PROFILE
   --candidate-profile --json`, with `QUERY.json` equal to
   `{"workflow_id":"command:r128:<native workflow id>"}`, authenticates retained
   month boundaries, exact calendar/source identities and sparse membership.
   It performs no task or validator execution. Original-intent inspection/replay
   uses captured native history after original project and timezone-input paths
   are removed.
6. Use ordinary native `rflow backup --workspace ... --output ...` and `flow
    restore --input ... --output ...` for supported histories. Restore is inactive;
    it imports no live executor, approval or remote-effect authority. Portable
    archive and collection/family scope holds remain separate.

    **Current candidate limitation:** the composed Python-plus-YAML monthly
    SOURCE witness exhausts the unchanged 200,000-unit native operation budget
    during backup's second SOURCE-history proof, before partition inventory.
    Neither its backup nor its composed restore is qualified. The separate
    native partition/Snapshot backup-and-inactive-restore control passes; that
    does not qualify the larger history. Do not enlarge the profile, omit a
    history, or bypass native authentication to obtain a successful backup.

For March 2024 in the pinned New York fixture, the civil interval is
`[2024-03-01, 2024-04-01)` and UTC endpoints are `1709269200` and `1711944000`:
31 civil days but one fewer elapsed UTC hour. The native pin retains the internal
offset transition rather than collapsing it into a fixed-duration month.

An invalid count/overflow is `INVALID_TIME_WINDOW`; an unproved horizon is
`CALENDAR_HORIZON_UNPROVEN`. Nonexistent/ambiguous month endpoints reject with
`NONEXISTENT_CALENDAR_BOUNDARY` / `AMBIGUOUS_CALENDAR_BOUNDARY`; there is no implicit
shift or fold choice. Missing capability is `UNSUPPORTED_STORE_CONTRACT`.
Corrupted native pins/receipts/calendar projections refuse as corruption; missing
or modified capture bytes refuse rather than executing source. Capacity/deadline
refusals do not authorize increasing a retained profile or renewing its budget.
