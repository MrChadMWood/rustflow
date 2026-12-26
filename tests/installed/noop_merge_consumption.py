"""Installed SQLite no-op merge advances confirmed consumption only (R32-W11).

Runs the stock `rflow backfill` campaign journey from
`daily_backfill_campaign.py` against the exact wheel: its day 3 is a
nonempty input whose rows already match the merge target. Afterwards the
retained native state is read through a separate read-only connection:

- the destination confirmation for that day reports zero changed rows and
  keeps the original operation, while the merge target has no extra receipt;
- the native acceptance of that confirmation consumed exactly that day's
  input in the campaign scope (the consumer position advances); and
- the acceptance carries no capture, bundle or target materialization.

The same journey also kills the first apply after its destination commit
and before native completion, and resolves that hold from the original
destination receipt (R32-W10).
"""

import argparse
import json
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from daily_backfill_campaign import installed_journey
from local_preview import require
from ordinary_retry import install_sqlite_venv


def verify(root):
    native_db = root / "campaign" / "native.sqlite"
    destination = root / "target.sqlite"
    with closing(sqlite3.connect(f"{native_db.as_uri()}?mode=ro", uri=True)) as native:
        consumptions = native.execute("""
            SELECT a.commit_id, a.consumption, a.captured, a.bundled, a.succeeded
            FROM accepted a WHERE a.consumption IS NOT NULL ORDER BY a.commit_id
        """).fetchall()
        consumed = native.execute(
            "SELECT scope, materialization, commit_id FROM consumed_input").fetchall()
    confirmations = {commit: json.loads(body) for commit, body, *_ in consumptions}
    noops = [commit for commit, body in confirmations.items() if body["changed_rows"] == 0]
    require(len(noops) == 1, f"expected exactly one zero-row merge confirmation: {confirmations}")
    [noop] = noops
    body = confirmations[noop]
    [(_, _, captured, bundled, succeeded)] = [row for row in consumptions if row[0] == noop]
    # Native materializations are read only from an accepted result bundle.
    require(succeeded == 1 and captured == 0 and bundled == 0,
            "the zero-row merge acceptance invented a capture, bundle or target materialization")
    applied = body["applied"]
    noop_inputs = [(scope, materialization) for scope, materialization, commit in consumed
                   if commit == noop]
    require(len(applied) == 1 and [m for _, m in noop_inputs] == applied
            and body["scope"]["consumer"] == "daily-merge"
            and len({scope for scope, *_ in consumed}) == 1,
            f"the zero-row merge did not consume exactly its confirmed input: {noop_inputs} {body}")
    # Every destination receipt is one confirmed consumption, including the no-op.
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as target:
        receipts = target.execute("SELECT count(*) FROM target_receipt").fetchone()[0]
    require(receipts == len(confirmations) == len({commit for *_, commit in consumed}),
            "destination receipts and confirmed consumptions diverged")
    print(f"No-op merge {noop}: changed_rows 0; consumed {applied[0]} in its scope; "
          "no capture, bundle or materialization; one destination receipt per consumption")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve(strict=True)
    try:
        with tempfile.TemporaryDirectory(prefix="rf-noop-merge-") as directory:
            root = Path(directory)
            flow, env = install_sqlite_venv(root, wheel)
            installed_journey(flow, env, root, 5)
            verify(root)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error) as error:
        print(f"FAIL installed no-op merge consumption (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed no-op merge consumption (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
