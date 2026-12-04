"""Private source-only cooperative deferral contract; no ordinary launch selector."""

from .local import _plan, _read_source, _task_entries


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
