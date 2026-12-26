"""Task-value decoding, loaded with the selected executor after permission."""

import base64
import struct
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .bootstrap import exact, require


def code_digest(tree, source):
    """Keep the plain AST identity; prepared identity also binds retained closure."""
    import ast
    import hashlib

    body = ast.dump(tree, annotate_fields=True, include_attributes=False).encode()
    prefix = next(
        (
            value
            for value in (
                "# rustflow-prepared-python/1\n# ",
                "# rustflow-prepared-python/2\n# ",
            )
            if source.startswith(value)
        ),
        None,
    )
    kind = "PYTHON_AST_V1"
    if prefix is not None:
        kind = (
            "PYTHON_PREPARED_AST_V2"
            if prefix.startswith("# rustflow-prepared-python/2")
            else "PYTHON_PREPARED_AST_V1"
        )
        body += b"\0" + source[len(prefix) :].split("\n", 1)[0].encode("utf-8")
    return kind, "sha256:" + hashlib.sha256(body).hexdigest()


def decode_value(value):
    require(type(value) is dict and type(value.get("tag")) is str)
    tag = value["tag"]
    if tag == "null":
        exact(value, {"tag"})
        return None
    if tag in ("text", "bool"):
        exact(value, {"tag", "value"})
        require(type(value["value"]) is (str if tag == "text" else bool))
        return value["value"]
    if tag == "int":
        exact(value, {"tag", "decimal"})
        decimal = value["decimal"]
        require(type(decimal) is str)
        digits = decimal[1:] if decimal.startswith("-") else decimal
        require(
            len(digits) <= 4096
            and digits.isascii()
            and digits.isdigit()
            and (digits == "0" or not digits.startswith("0"))
            and decimal != "-0"
        )
        return int(decimal)
    if tag == "bytes":
        exact(value, {"tag", "base64url"})
        encoded = value["base64url"]
        require(type(encoded) is str)
        raw = base64.b64decode(
            encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True
        )
        require(base64.urlsafe_b64encode(raw).decode().rstrip("=") == encoded)
        return raw
    if tag == "f64":
        import math

        exact(value, {"tag", "bits"})
        bits = value["bits"]
        require(
            type(bits) is str
            and len(bits) == 16
            and all(c in "0123456789abcdef" for c in bits)
        )
        (number,) = struct.unpack(">d", bytes.fromhex(bits))
        require(math.isfinite(number))
        return number
    if tag == "list":
        exact(value, {"tag", "items"})
        require(type(value["items"]) is list)
        return [decode_value(item) for item in value["items"]]
    if tag == "map":
        exact(value, {"tag", "entries"})
        require(type(value["entries"]) is dict)
        return {key: decode_value(item) for key, item in value["entries"].items()}
    raise ValueError("UNSUPPORTED_TASK_VALUE")
