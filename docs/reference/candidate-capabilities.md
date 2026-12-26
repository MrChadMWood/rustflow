> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Current candidate capabilities

RustFlow does not yet offer a generally supported installation, approved default
profile, or cross-platform release. Start with the narrow Linux routes below;
the current candidate is not the scope of the full product obligations.

| If you want to… | Current route and boundary |
| --- | --- |
| Build `rflow` from source | Use the [locked native build](../development/build-and-test.md#build-the-native-cli) on an already prepared host. This is not an installer. |
| Read a native result without Python | Native help, version, and passive inspection need no Python or uv process. Data reads still require the applicable explicit profile. See [native records](../formats/native-record.md) and [command results](../formats/command-result.md). |
| Run an ordinary Python workflow | The [quickstart](../runbooks/local-candidate-quickstart.md) uses a prepared Linux x86-64 GNU host, the explicit builder candidate profile, and explicit project trust. It admits the exact reviewed CPython 3.13.15 executable and pinned library tree, including the admitted relocation of those bytes. A matching version string is not enough. The run uses the embedded SDK; it does not install an interpreter or a wheel. |
| Include already selected dependencies | [Prepare an explicit closure](#prepare-an-explicit-closure) from compatible local hashed wheels. The copy-only route requires neither an installer nor a resolver. It is not general wheel installation. |
| Validate and accept a native JSON result | Follow the [native JSON publication guide](../runbooks/native-publication-candidate.md). An exact-version check and an explicit expected-parent publication are separate from task success. This does not qualify shared authority or external providers. |
| Test a linked native artifact outside the checkout | The local x86-64 GNU/Linux smoke in `tools/package_smoke.py` checks a linked `rflow` built from a committed source cut. It checks help, version, and passive history in an isolated test environment using required host ELF libraries; it does not ship those libraries or qualify an SDK, workflow execution, or installation. The tar is a diagnostic artifact only; redistribution is not cleared. |
| Reuse or recover work | [Bounded eligible whole-group reuse](../runbooks/workflow-reuse-candidate.md) is distinct from same-intent replay. [Pending-reuse application and its writer](../adr/lifecycle-authority.md) remain held. An inactive restore never grants continuation or dispatch authority. |

## Profiles and evidence

`profiles/candidates/` contains unapproved test inputs, not a platform matrix.
The quickstart explicitly selects `builder-linux.json`; native inspection and
specialized tests use the profiles named by their procedures. Do not substitute
a larger development profile for a refused or unrun original-profile check.
The unit of evidence is the selected source, build, profile, and fixture—not
all routes that use the same command name.

[Developer verification](../development/build-and-test.md#find-the-contract-for-a-change)
distinguishes the static acceptance map from actual runs. A successful focused
check, expected refusal, or documentation build does not qualify installation,
a new platform, or a default profile. The native evidence checker validates
necessary record and digest joins; it does not approve public claims or attest
that the observations occurred.

## Prepare an explicit closure

Resolve the full compatible wheel set separately with tooling of your choice.
Supply every selected local wheel and its expected SHA-256, including transitive
dependencies, with `--resolved-wheels` and repeated `--dependency-wheel PATH SHA256`.
Compatibility selection (including version constraints, Python requirements,
markers, and extras) remains the caller's responsibility. The helper checks the
inputs and copies only admitted content; it does not run package code, resolve
dependencies, generate script wrappers, or install at execution time. Wheels
requiring console or GUI wrapper generation are refused by this direct route.

See the [prepared project format and example](../formats/prepared-python-project-v1-candidate.md)
for the explicit flags and bounds. The pure-Python closure is separate from the
limited native-extension candidate; neither grants ambient site-package access
or general platform support.

## Not established by these routes

- Installed SDK distribution, arbitrary Python builds, broader filesystem or
  platform support, hard-enforcement qualification, and general release.
- Shared PostgreSQL transactional authority is a retained deployment obligation,
  [not a local prerequisite](../adr/operational-profiles.md) or a qualified route.
- Historical reader compatibility needs its own exact inputs; a current
  executable is not a historical reader. See [developer verification](../development/build-and-test.md#select-tests).
