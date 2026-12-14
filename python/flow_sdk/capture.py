"""Declarations for owner-issued stock capture tasks in the local preview."""

import ast

_ORDERS_DECLARATION = """\
from flow_sdk.capture import orders_snapshot
from flow_sdk.local import task

@task
def extract_orders():
    return orders_snapshot()
"""


def orders_snapshot():
    """Select the stock orders reader in ``flow capture ordinary-poll``.

    Source access and completion are issued by a separate private owner plan.
    Calling this marker as an ordinary Python function grants no authority.
    """
    raise RuntimeError("orders_snapshot requires an owner-issued ordinary capture")


def _read_declaration(path):
    from .local import _SOURCE_LIMIT, _read_regular_file

    source = _read_regular_file(path, _SOURCE_LIMIT, "ordinary capture declaration")
    try:
        actual = ast.dump(ast.parse(source.decode("utf-8")))
    except (ValueError, SyntaxError, RecursionError):
        raise ValueError("invalid ordinary capture declaration") from None
    if actual != ast.dump(ast.parse(_ORDERS_DECLARATION)):
        raise ValueError("ordinary capture requires the standalone extract_orders declaration")
    # Pass the same bytes that were checked, not a path to reopen after claim.
    return source
