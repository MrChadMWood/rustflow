"""A frozen PreviewStore materialization store for the PreviewStore route's readers' tests.

`rflow materialize` runs on the execution engine. The catalog readers of
old local materialization stores (`rflow catalog export-sqlite ...
local-materialization-v1`, the PostgreSQL catalog reader and the workspace
export of old stores) are still tested on stores that the frozen native
`materialize` command writes; `fixtures/old_materialization_store.py`
drives it from an installed venv.
"""

from pathlib import Path

FIXTURES = Path(__file__).resolve().parent / "fixtures"
FIXTURE = FIXTURES / "old_materialization_store.py"

# A scalar chain into one asset producer (the PreviewStore route's dependent shape).
ASSET = "sales:totals"
SOURCE = (Path(__file__).resolve().parents[1] / "fixtures/store/dependent_scalar_materialization.py").read_text(
    encoding="utf-8"
)


def command(flow, source, cas, *, db=None):
    """The argv that writes an old store from `source` with the venv of `flow`
    (its `bin/rflow`): `db` is a SQLite path, or None for --postgres."""
    backend = ["--postgres"] if db is None else ["--db", str(db)]
    return [str(Path(flow).with_name("python")), "-I", "-B", str(FIXTURE), str(source),
            *backend, str(cas)]
