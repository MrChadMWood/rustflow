# Implementation evidence location

Current task receipts are under `tasks/`; candidate input probes and inventories
are under `candidates/`. They explicitly identify their slice and remaining
whole-case gaps. The pre-implementation reference and packaging tests are not
native runtime qualification.

Follow `docs/baseline/supporting/work_item_contracts.json` and the acceptance register. A task's intended small evidence path is `qualification/tasks/<task>/<build>/<profile>/receipt.json`; replace placeholders with real identities. LF-T040 implements actual source-bound evidence validation/joins. This file does not introduce a competing receipt schema.

Bind actual source/dirty-tree, lock/toolchain/dependency, profile and command/output information; preserve failures, partial cases and limits. A receipt closes only its stated slice, not every joined acceptance case. Include named review without fabricating independent reviewers. Source/contract/profile changes invalidate affected evidence; rehashing stale results is not requalification.

Keep sanitized small receipts and indexes trackable in Git. `raw/` and `scratch/` are ignored local work areas. Keep large raw data at retrievable, digested locations under the project's privacy/retention rules; do not put credentials or giant logs in the ledger. Historical review evidence remains frozen under `docs/baseline/evidence/review/`; packaging logs remain separate under `docs/packaging-evidence/`.

The slice recorder now builds into a fresh task-owned target directory and
retains executed native binaries at `qualification/raw/builds/<sha256>/flow`,
referenced by the build manifest. It also preserves the previous local binary
by digest before future builds replace it. These local ignored artifacts must
be archived before deleting qualification raw storage; a digest alone cannot
recover deleted bytes. This is internal evidence retention, not publication or
distribution clearance. Untracked loop state may be explicitly recorded and
excluded; tracked product changes before/during qualification still fail.
