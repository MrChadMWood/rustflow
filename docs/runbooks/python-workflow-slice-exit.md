> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# LF-T008 local Python workflow slice exit

This is a historical recipe. On the maintained checkout `--task-exit` returns
4/BLOCKED; the commands below describe the recorded source cut with its exact
prepared inputs. Current authoring progress uses maintained Python selection
and structural contract checks, which do not replace the historical exit.

The implemented candidate is native public source compile/run plus a thin client,
finite all_success json/file DATA, typed context, fresh qualified prepared workers,
durable output/command outcomes and passive inspection. It is not the full release,
support matrix, YAML parity, general recovery/GC or complete environment closure.
See `qualification/reviews/LF-T008/task-exit-audit.md` for exact joins/dispositions.

From the repository root, the nonmutating readiness command is:

```sh
.venv-dev/bin/python -B tools/record_slice.py LF-T008 --task-exit --plan
```

Exit 4/BLOCKED is expected for the current mixed implementation/harness tree.
The report binds input digests, actual HEAD, unexpected tree count/list/digest and
the required task receipt path. It executes no product tests and creates no
qualification receipt. A READY report means only that checks may be executed.

After a real clean source checkpoint is available, execute the same command
without `--plan`:

```sh
.venv-dev/bin/python -B tools/record_slice.py LF-T008 --task-exit
```

The recorder runs dependency policy, fmt/Clippy, workspace Rust, builder, workflow,
context, file output, file DATA, public SOURCE/identity and full developer/reference
checks in a fresh offline nonincremental target. It requires named native evidence
packets, zero skips/ignored/filtered/failures, archived `rflow`, trusted_builder,
task_context and python_workflow binaries, and unchanged clean source/HEAD. Exact
source/lock/toolchain/profile/dirty-state bindings and the scoped review are kept.
The create-only task output is:

```text
qualification/tasks/LF-T008/<actual-source-prefix>/prepared-python-linux-candidate/receipt.json
```

Do not reuse a historical component receipt as that exit, relabel old evidence,
exempt tracked harness files, invent a commit/reviewer or reset user work. Preserve
the main index and existing qualified worktrees; an isolated checkpoint must bind
real source and input objects. A blocked/missing clean checkpoint is not proof of
task completion. Inspect the resulting receipt/raw checks before updating the
live ledger, and leave whole joined cases partial where later procedure remains.
