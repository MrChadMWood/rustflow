# RustFlow documentation

RustFlow runs finite task and data workflows locally. It records execution and
its results so you can inspect a completed workflow without rerunning it.

## Start here

- [Run and inspect a local workflow](runbooks/local-candidate-quickstart.md)
  creates a fresh workspace, runs two dependent Python tasks, and inspects the
  retained result. This is a prepared Linux development candidate route, not a
  generally supported release. Use the explicit candidate profile and compatible
  prepared CPython interpreter described there. This route does not install RustFlow
  or provision an interpreter.
- [Check and publish native JSON](runbooks/native-publication-candidate.md)
  shows how to generate an exact-version check and request explicit publication.
- [Understand the native engine](architecture/engine.md) explains which component
  owns declarations, execution, durable results, and acceptance.

## Build, test, and check support

- [Current candidate capabilities](reference/candidate-capabilities.md): find the
  actual Linux routes, prerequisites, and limits, including what is not shipped
  or enabled. There is no generally supported installation yet.
- [Build and test from source](development/build-and-test.md): find the locked
  source build, exact developer and compatibility test selections, and
  acceptance contract lookup.

## Look up behavior

| Question | Reference |
| --- | --- |
| What does a command exit actually tell me? | [Command results](formats/command-result.md) |
| What makes a repeated request a replay? | [Workflow reuse](runbooks/workflow-reuse-candidate.md) |
| How do I prepare Python modules and dependencies? | [Prepared Python projects](formats/prepared-python-project-v1-candidate.md) |
| How does workspace initialization or recovery work? | [Storage operations](runbooks/storage.md) |
| How are records read without a Python interpreter? | [Native records](formats/native-record.md) |

## Architecture decisions

| Decision | What it protects |
| --- | --- |
| [RF-SDK-FIRST-002: prepared Python and existing SDKs](adr/sdk-first.md) | Ordinary integration without a required provider catalog or a second engine. |
| [Native acceptance](adr/native-acceptance.md) | Exact-version checks and one fenced writer, separate from executor success. |
| [Explicit operational profiles](adr/operational-profiles.md) | Exact resource and authority scope; local core and shared deployment are separate. |
| [Lifecycle and authority](adr/lifecycle-authority.md) | Replay, conservative reuse, honest external uncertainty, and inactive restore. |
| [Identity and compatibility](adr/identity-and-compatibility.md) | Immutable identity and explicit storage/reader compatibility without silent migration. |

Successful execution is not evidence of successful publication. A development
candidate's passing example is not an approved default profile, cross-platform
qualification, or an installation promise. Do not infer support for wider repair,
shared authority, or external effects from the local example.
