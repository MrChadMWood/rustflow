"""Checked nonsecret configuration for ordinary local SQLite execution."""

from dataclasses import dataclass
from hashlib import sha256
import json
import re

__all__ = ["ConfigSnapshot"]

_FIELD = re.compile(r"[A-Za-z_][A-Za-z_0-9]{0,63}\Z")
_DOMAIN = b"rustflow/local/config-snapshot/v1\0"


@dataclass(frozen=True, slots=True, init=False, repr=False)
class ConfigSnapshot:
    """Copy and check explicit nonsecret values against an exact field schema.

    Both arguments must be plain dictionaries with the same 1–16 ASCII
    identifier keys. Schema entries are ``bool``, ``int`` (signed i64) or
    ``str`` (at most 256 strict UTF-8 bytes). There is no coercion, lookup
    or redaction; accepted values are stored in generated source and JSON.
    """

    _payload: bytes

    def __init__(self, values, *, schema):
        if hasattr(self, "_payload"):
            raise TypeError("cannot reinitialize a configuration snapshot")
        if type(schema) is not dict or type(values) is not dict:
            raise ValueError("configuration requires plain schema and value dictionaries")
        if not 1 <= len(schema) <= 16 or len(values) != len(schema):
            raise ValueError("configuration requires 1 to 16 fields and an exact schema match")
        schema, values = schema.copy(), values.copy()
        if any(type(name) is not str or not _FIELD.fullmatch(name)
               for mapping in (schema, values) for name in mapping):
            raise ValueError("configuration fields must be ASCII identifiers of at most 64 characters")
        if values.keys() != schema.keys():
            raise ValueError("configuration fields do not match the schema")
        for name, kind in schema.items():
            if kind is not bool and kind is not int and kind is not str:
                raise ValueError(f"configuration field {name} has an unsupported schema type")
            value = values[name]
            if type(value) is not kind:
                raise ValueError(f"configuration field {name} requires {kind.__name__}")
            if kind is int and not -(2**63) <= value < 2**63:
                raise ValueError(f"configuration field {name} requires a signed 64-bit integer")
            if kind is str:
                if len(value) > 256:
                    raise ValueError(f"configuration field {name} exceeds 256 UTF-8 bytes")
                try:
                    size = len(value.encode("utf-8"))
                except UnicodeEncodeError:
                    raise ValueError(f"configuration field {name} requires strict UTF-8") from None
                if size > 256:
                    raise ValueError(f"configuration field {name} exceeds 256 UTF-8 bytes")
        payload = json.dumps(
            values, sort_keys=True, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        object.__setattr__(self, "_payload", payload)

    @property
    def identity(self):
        """Content ID of the canonical typed values, not a plan or blob ID."""
        return f"sha256:{sha256(_DOMAIN + self._payload).hexdigest()}"


def _lower(snapshot, source):
    if type(snapshot) is not ConfigSnapshot:
        raise ValueError("config requires a checked ConfigSnapshot")
    return (
        f"{source}\n\n"
        f"# Nonsecret configuration: {snapshot.identity}\n"
        '@task(output_codec="json")\n'
        "def configuration():\n"
        f"    return {ascii(json.loads(snapshot._payload))}\n"
    )
