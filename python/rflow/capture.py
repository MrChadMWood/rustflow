"""Declarations for owner-issued capture tasks in the local preview."""

import ast

_ORDERS_DECLARATION = """\
from rflow.capture import orders_snapshot
from rflow.local import task

@task
def extract_orders():
    return orders_snapshot()
"""

_SEALED_JSON_DECLARATION = """\
from rflow.capture import sealed_json_rows
from rflow.local import task

@task
def capture_rows():
    return sealed_json_rows()
"""


def orders_snapshot():
    """Select the stock orders reader in ``rflow capture task-poll``.

    Source access and completion are issued by a separate private owner plan.
    Calling this marker as a plain Python function grants no authority.
    """
    raise RuntimeError("orders_snapshot requires an owner-issued capture")


def sealed_json_rows():
    """Select the sealed local JSON rows reader under a private owner plan."""
    raise RuntimeError("sealed_json_rows requires an owner-issued capture")


def _read_declaration(path):
    from .local import _SOURCE_LIMIT, _ast_shape, _read_regular_file

    source = _read_regular_file(path, _SOURCE_LIMIT, "capture declaration")
    try:
        actual = _ast_shape(ast.parse(source.decode("utf-8")))
    except (ValueError, SyntaxError, RecursionError, MemoryError):
        raise ValueError("invalid capture declaration") from None
    for marker, declaration in (
        ("python-declaration", _ORDERS_DECLARATION),
        ("sealed-json-declaration", _SEALED_JSON_DECLARATION),
    ):
        if actual == _ast_shape(ast.parse(declaration)):
            # Pass the checked bytes, not a path to reopen after claim.
            return marker, source
    raise ValueError("capture requires a standalone stock orders or sealed JSON rows declaration")
