"""Run an installed workspace catalog journey and keep its published export.

Usage (CATALOG_BROWSER_PYTHON, from the repository root):

    python -B web/app/tests/keep_installed_export.py sqlite INSTALLED_FLOW OUT_DIR
    python -B web/app/tests/keep_installed_export.py postgres WHEEL OUT_DIR

Runs web/catalog/workspace_browser_test.py or
workspace_postgres_browser_test.py unchanged (their legacy-reader journey must
pass) and copies the served catalog directory, as `flow catalog` published it
with RustFlow stopped, to OUT_DIR for `browser_test.py real`.
"""

import shutil
import sys
import tempfile
from pathlib import Path

CATALOG = Path(__file__).resolve().parents[2] / "catalog"
sys.path.insert(0, str(CATALOG))


def keep(catalog, out):
    shutil.copytree(catalog, out, symlinks=False)
    print(f"kept {catalog} -> {out}")


def main():
    mode, artifact, out = sys.argv[1], sys.argv[2], Path(sys.argv[3]).resolve()
    assert not out.exists(), f"{out} exists"
    if mode == "sqlite":
        import workspace_browser_test as t
        inner = t.publish

        def publish(flow, work, catalog):
            # Keep the export as published, before the journey's own tamper check.
            result = inner(flow, work, catalog)
            keep(catalog, out)
            return result
        t.publish = publish
        flow = Path(artifact).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="rf-workspace-static-") as scratch:
            t.browse(flow, Path(scratch))
    elif mode == "postgres":
        import workspace_postgres_browser_test as t
        inner = t.browse

        def browse(host, *args):
            try:
                inner(host, *args)
            finally:
                keep(host / "catalog", out)
        t.browse = browse
        sys.argv = [t.__file__, artifact]
        t.main()
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main()
