# Maintained Python development policy

Recovery code is ordinary readable Python. Source whitespace and public API
documentation are not transport budgets. SDK and worker code use Ruff 0.14.0
formatting/lint and mypy 1.18.2 under prepared Python 3.13.15. New tooling is
development-only, pinned/hash-bound in `tools/requirements-quality.txt`; existing
runtime/interpreter/Cargo pins remain unchanged.

The owner authorized recovery tooling through G1. The current preparation uses
existing uv and standard PyPI wheels, isolated to `.venv-quality` in this repo:

```sh
uv --cache-dir .cache/uv venv --offline --python .venv-dev/bin/python .venv-quality
uv --cache-dir .cache/uv pip install --python .venv-quality/bin/python --require-hashes --only-binary :all: --index-url https://pypi.org/simple -r tools/requirements-quality.txt
.venv-quality/bin/ruff format --check python/flow_sdk python/rustflow_worker tools/tests/test_prepared_projects.py tools/tests/test_storage_format_layers.py tools/tests/test_storage_populated_history.py
.venv-quality/bin/ruff check python/flow_sdk python/rustflow_worker tools/tests/test_prepared_projects.py tools/tests/test_storage_format_layers.py tools/tests/test_storage_populated_history.py
.venv-quality/bin/mypy --config-file mypy.ini
```

After preparation the checks can run offline. Hash-locked acquisition is distinct
from test execution; it does not install packages into runtime workers or the
prepared `.venv-dev` environment. The selected Linux Ruff wheel's hash is checked
against PyPI release metadata. Development-tool licensing does not resolve the
product's remaining redistribution gate, LF-T045. See [NOTICE.md](../../NOTICE.md)
for the selected source license.

`ruff.toml` selects maintained SDK/workers and the changed recovery suites, not
frozen evidence, baseline copies, archived readers or all legacy tests. Its only
per-file lint exceptions are E402 in the two native bootstraps: their isolation
checks intentionally precede stdlib imports. There is no undefined-name blanket
exception. TYPE_CHECKING imports describe the helpers supplied by native source
composition, without importing another bootstrap at execution time. These entry
scripts are composed by native code; user project modules remain normal Python
modules and support future imports/docstrings.

Mypy checks bodies of unannotated functions too; this is not a claim that every
public/internal field is fully statically typed. Public task options have explicit
signatures/annotations. Preserve runtime validation of unresolved values and the
native authority boundaries independently of static checks. Formatting, lint and
type checking are necessary development gates, not native product qualification.
