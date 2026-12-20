"""Type-checks clean: ``task.output`` is typed as the producer's return type."""

from typing import Any, assert_type

from flow_sdk import Output, task
from flow_sdk.authoring import Task
from flow_sdk import local


@task
def captured() -> list[dict[str, int]]:
    raise RuntimeError("requires linked capture input")


@task(codec="json")
def count_orders(rows: list[dict[str, int]] = captured.output) -> int:
    return len(rows)


@task(outputs={"left": Output(), "right": Output()})
def split() -> dict[str, int]:
    return {"left": 1, "right": 2}


@task
def use_right(value: int = split.named_output("right")) -> int:
    return value


assert_type(captured, Task[[], list[dict[str, int]]])
assert_type(captured.output, list[dict[str, int]])
assert_type(count_orders.__wrapped__(rows=[]), int)
assert_type(split.named_output("left"), Any)


@local.task(output_codec="json")
def local_captured() -> list[dict[str, int]]:
    raise RuntimeError("requires linked capture input")


@local.task
def local_count(rows: list[dict[str, int]] | None = local_captured.output) -> int:
    return 0 if rows is None else len(rows)


assert_type(local_captured.output, list[dict[str, int]])
assert_type(local_count(rows=[]), int)
