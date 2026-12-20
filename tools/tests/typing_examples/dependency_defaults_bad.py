"""Each ``# E:`` line is a type error a checker must report (three in all)."""

from flow_sdk import task
from flow_sdk import local


@task
def captured() -> list[int]:
    return []


@task
def wrong(rows: str = captured.output) -> int:  # E: list[int] is not str
    return len(rows)


@local.task
def local_captured() -> list[int]:
    return []


@local.task
def local_wrong(rows: str = local_captured.output) -> int:  # E: list[int] is not str
    return len(rows)


local_wrong(rows=3)  # E: int is not str
