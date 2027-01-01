from pathlib import Path

from rflow.local import Evaluation, RunRequest, sensor


@sensor(every="5m")
def new_files(cursor):
    # The cursor is the last file name this sensor has seen.
    seen = cursor or ""
    names = sorted(path.name for path in Path("inbox").glob("*.csv") if path.name > seen)
    return Evaluation(
        [RunRequest("load", key=name, params={"file": name}) for name in names],
        cursor=names[-1] if names else seen,
    )
