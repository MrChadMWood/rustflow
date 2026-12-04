"""Private cooperative deferral authoring and source-fixture lifecycle."""

from .local import (
    _absolute_path,
    _db_path,
    _encode,
    _execution_args,
    _native,
    _plan,
    _read_source,
    _report,
    _task_entries,
)


# Hex and the response envelope must fit the existing worker reply bound.
CHECKPOINT_LIMIT = 2048


class _Defer:
    def __init__(self, delay_ms, checkpoint):
        self.delay_ms = delay_ms
        self.checkpoint = checkpoint


def defer(*, delay_ms, checkpoint):
    """Return a cooperative end. Only an opted-in first dispatch may use it."""
    return _Defer(delay_ms, checkpoint)


def _declarations(source):
    code, tasks = _plan(source, allow_assets=False, allow_deferral=True)
    if not any("deferral" in options for options in tasks.values()):
        raise ValueError("private deferral plan needs an explicit opt-in")
    return code, tasks


def _execution_plan(path):
    source = _read_source(path)
    _, tasks = _declarations(source)
    return {"version": 1, "source": source, "tasks": _task_entries(tasks)}


def _request(command, db, *, source=None, workers=1, package=False):
    arguments = ["--db", _db_path(db)]
    running = command != "inspect"
    if running:
        if type(workers) is not int or workers not in (1, 2):
            raise ValueError("workers must be 1 or 2")
        args = ([command, *arguments, "--workers", str(workers)] if package else
                _execution_args(command, arguments, workers))
        frame = _encode(_execution_plan(source))
    else:
        args, frame = [command, *arguments], None
    return ["__sqlite_deferral_candidate", *args], frame


def _invoke(command, db, *, engine, source=None, workers=1):
    engine = _absolute_path(engine, "candidate requires an absolute engine path",
                            require_absolute=True)
    request = _request(command, db, source=source, workers=workers)
    return _report(_native(request, capture=True, _engine=engine),
                   running=command != "inspect", _allow_deferral=True)


def run(source, db, *, engine, workers=1):
    return _invoke("run", db, engine=engine, source=source, workers=workers)


def inspect(db, *, engine):
    return _invoke("inspect", db, engine=engine)


def resume(source, db, *, engine, workers=1):
    return _invoke("resume", db, engine=engine, source=source, workers=workers)
