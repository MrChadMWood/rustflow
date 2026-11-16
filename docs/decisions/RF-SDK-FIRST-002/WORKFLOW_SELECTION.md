# Native finite workflow target selection

Under the owner-directed full G2 continuation, explicit SOURCE/workflow `targets`
select canonical `{task_path, output_name}` pairs. A null output names the whole
task; a named output requests that port. The native planner includes every DATA
and CONTROL ancestor. Each included task executes all its declared ports and
effects, including sibling outputs, through the existing scheduler/writer.
An explicitly named output is a required workflow goal even if the task declares
that port optional: ABSENT cannot satisfy that request. Whole-task targets retain
the declared task contract, including optional absence. The Plan explains this
distinction; it does not change worker declarations or invent a Result.

The immutable command retains the exact requested targets. The Plan distinguishes
explicit selected units from expanded execution units and gives target, ancestor
or whole-task-sibling reasons. Child command membership must equal the derived
closure; missing/extra children, parent selection substitution and changed-intent
replay refuse. A selection does not authorize reuse, remote cancellation,
cross-coordinate inputs, or publication. Opaque tasks remain noncacheable.

Absent targets retain the earlier full-workflow preimages and behavior. Present
empty/null/malformed/duplicate/noncanonical targets refuse; unknown tasks/ports
refuse after native construction and before workflow/task admission. SOURCE and
its reserved workflow must preserve both targets and any partition selection.

This is required lf/2 semantic contract `workflow-selection:1`, with no SQL
change, implicit migration or reinterpretation of historical records. Existing
stores and retained readers require matched semantic manifests. Independent
populated predecessor/current reader refusal and no-mutation controls remain
required before an affected development exit.

Selected native captures use explicit producer capability `TASK_ANCESTOR_CLOSED`.
Its declared task set must be ancestor-closed in the pinned definition; its
footprint includes every port and effect of every included task, and all declared
same-task asset siblings remain bound. Materialization requires that declared task
set to equal its verified native workflow Plan's execution task set. A different
closed subset is not interchangeable. Ordinary captures retain WHOLE_DEFINITION
preimages. This enum extension is covered by required `workflow-selection:1`.

This supplies native explicit execution selection, not general graph-backed
asset authoring, per-output task execution or conservative reuse/repair completion.
Whole-task footprints and full G2/task/release gates remain intact.

Deterministic unknown-target rejection after successful native compilation uses
required successor `source-rejection:1`. A SOURCE_COMMAND_REJECTED terminal fact
retains the source/compiler history, exact request and WORKFLOW_TARGET_NOT_FOUND;
it asserts no workflow/task start and observed builder quiescence. Native writer
proofs, all pending-output/worker/launch fences and owner checks precede this
classification. Other errors, crashes and uncertain operations remain fenced.
Replaying/inspecting the rejected intent reports the same error; a corrected fresh
intent may run in the same workspace. Rejected SOURCE does not confer publication
or workflow-parent execution authority. No rows are cleared or migrated and the
physical SQL layout is unchanged; old/current stores require matched readers.
