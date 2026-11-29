# Ordinary Python process selection

`flow_runtime::python_environment::PythonEnvironment` builds a `Command` from a
locally configured interpreter path or an existing standard venv directory. It
does not search `PATH`, activate the venv, or resolve the interpreter symlink.
Relative selections are made absolute in the caller's working directory, so a
later child working directory is independent of launch selection. An absent or
unlaunchable selection fails at spawn; it never falls back to system Python.
There is no candidate profile, exact executable/tree hash or host admission in
this helper. An optional lock or immutable image can be implemented separately.

`command()` uses `-E` so ambient `PYTHONHOME`, `PYTHONPATH` and other `PYTHON*`
settings do not configure Python. Normal site initialization and venv packages
still work. The command otherwise inherits its environment unless the caller
configures it; `-E` is not secret filtering. Both the interpreter and its
environment (including startup/import hooks) must be trusted local configuration.

`provenance_command()` uses the same selection to report implementation, Python
and implementation versions, platform, architecture and venv status as JSON.
The probe does not record paths, variable values, package lists or host IDs. It
is a separate process, so its self-report describes that launch only, not the
exact execution environment of a later task. Local executable paths are useful
for diagnosis, not durable artifact references or reuse keys. Neither diagnostic
metadata nor a matching report validates input or serialization compatibility.

This is a building block for a future native Python worker: bind the trusted
local selection, then dispatch the task command only after committed admission,
outside SQL. The caller owns output validation and bounds, environment and secret
provisioning, deadlines, process supervision and durable result preparation.
Do not translate process errors into successful returns or use this helper to
dispatch protected work outside its admission and recovery rules. Neither the
legacy executor nor the native worker is changed by this slice.

## Local evidence and limits

```sh
cargo test -p flow-runtime --test python_environment --locked --offline
```

The fixture uses installed `python3` to find a base interpreter, creates a real
symlinked venv with `venv --without-pip`, and launches a script that imports a
module only in that venv. It also compares interpreter and venv reports and checks
that a missing venv fails at spawn. This requires the local Python `venv` module,
not pip, network access, a custom interpreter or a running service.

Validated on Linux x86_64 with CPython 3.14.7. The fixture is Unix-only; macOS and
the Windows `Scripts/python.exe` layout are not qualified by this run. This helper
applies no process-tree, resource, isolation or cancellation controls on any
platform. Child exit or cancellation would not establish that a descendant or
external effect stopped. Packaging, CLI/SDK integration, cross-host artifact
reachability and protected/remote execution are outside this slice.
