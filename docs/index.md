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

## Look up behavior

| Question | Reference |
| --- | --- |
| What does a command exit actually tell me? | [Command results](formats/command-result.md) |
| What makes a repeated request a replay? | [Workflow reuse](runbooks/workflow-reuse-candidate.md) |
| How do I prepare Python modules and dependencies? | [Prepared Python projects](formats/prepared-python-project-v1-candidate.md) |
| How does workspace initialization or recovery work? | [Storage operations](runbooks/storage.md) |
| How are records read without a Python interpreter? | [Native records](formats/native-record.md) |
| Why is publication not delegated to an executor? | [Native acceptance decision](adr/native-acceptance.md) |

Successful execution is not evidence of successful publication. A development
candidate's passing example is not an approved default profile, cross-platform
qualification, or an installation promise. Do not infer support for wider repair,
shared authority, or external effects from the local example.
