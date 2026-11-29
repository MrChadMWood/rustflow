# Maintained Python development policy

Keep Python source, signatures and docstrings readable. Do not compress user APIs
or code text to fit an internal transport budget. The adopted product target uses
ordinary environments; contributor tool pins do not impose a custom interpreter
tree on product users.

`pyproject.toml`/`uv.lock` provide optional `quality`, `docs` and `memory` groups.
The existing `tools/requirements-quality.txt` and `tools/requirements-dev.lock`
retain earlier reproducible contributor inputs. Use an environment appropriate
to those declared tools; update dependency pins deliberately when needed.
No old LF approval or exact candidate-runtime prerequisite applies merely to
running contributor tooling.

Use Ruff and mypy for their configured maintained source scope. Formatting,
linting and static typing complement runtime validation; they do not qualify
native state transitions or prove arbitrary Python side effects safe. Preserve
transactional declaration behavior, clear errors and secret hygiene. Update
tool configuration with changes to the actual package boundary.

See [build and test](build-and-test.md) and [public docs](public-docs.md) for focused
verification. Keep generated outputs/caches outside source and report missing
tools accurately. License/attribution files remain the source for the actual
software being shipped; the old LF-T045 gate is not inherited architecture.
