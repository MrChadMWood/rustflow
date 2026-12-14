"""Declarations for owner-issued capture tasks in the local preview."""

import ast

_ORDERS_DECLARATION = """\
from flow_sdk.capture import orders_snapshot
from flow_sdk.local import task

@task
def extract_orders():
    return orders_snapshot()
"""

_SEALED_JSON_DECLARATION = """\
from flow_sdk.capture import sealed_json_rows
from flow_sdk.local import task

@task
def capture_rows():
    return sealed_json_rows()
"""


def orders_snapshot():
    """Select the stock orders reader in ``flow capture ordinary-poll``.

    Source access and completion are issued by a separate private owner plan.
    Calling this marker as an ordinary Python function grants no authority.
    """
    raise RuntimeError("orders_snapshot requires an owner-issued ordinary capture")


def sealed_json_rows():
    """Select the sealed local JSON rows reader under a private owner plan."""
    raise RuntimeError("sealed_json_rows requires an owner-issued ordinary capture")


def _read_declaration(path):
    from .local import _SOURCE_LIMIT, _read_regular_file

    source = _read_regular_file(path, _SOURCE_LIMIT, "ordinary capture declaration")
    try:
        actual = ast.dump(ast.parse(source.decode("utf-8")))
    except (ValueError, SyntaxError, RecursionError):
        raise ValueError("invalid ordinary capture declaration") from None
    for marker, declaration in (
        ("python-declaration", _ORDERS_DECLARATION),
        ("sealed-json-declaration", _SEALED_JSON_DECLARATION),
    ):
        if actual == ast.dump(ast.parse(declaration)):
            # Pass the checked bytes, not a path to reopen after claim.
            return marker, source
    raise ValueError("ordinary capture requires a standalone stock orders or sealed JSON rows declaration")
