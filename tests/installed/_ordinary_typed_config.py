"""Fixture-only lowering for one explicit, nonsecret Python configuration."""

import ast
import hashlib
import json
import warnings
from dataclasses import dataclass

_FIELDS = {"enabled": bool, "count": int, "label": str}
_SOURCE_BYTES = 4096
_LABEL_BYTES = 256


class ConfigError(ValueError):
    """A declaration refusal that does not quote offered values or source."""


def _error(message, node=None):
    prefix = "" if node is None else f"line {node.lineno}: "
    return ConfigError(prefix + message)


def _check_value(name, value, node=None):
    kind = _FIELDS[name]
    if type(value) is not kind:
        raise _error(f"CONFIG.{name} requires {kind.__name__}", node)
    if kind is int and not -(2**63) <= value < 2**63:
        raise _error("CONFIG.count requires a signed 64-bit integer", node)
    if kind is str:
        try:
            raw = value.encode("utf-8")
        except UnicodeEncodeError:
            raise _error("CONFIG.label requires strict UTF-8", node) from None
        if len(raw) > _LABEL_BYTES:
            raise _error("CONFIG.label exceeds 256 UTF-8 bytes", node)


@dataclass(frozen=True, slots=True)
class _Snapshot:
    enabled: bool
    count: int
    label: str

    def __post_init__(self):
        for name in _FIELDS:
            _check_value(name, getattr(self, name))

    def values(self):
        return {name: getattr(self, name) for name in _FIELDS}

    @property
    def identity(self):
        payload = json.dumps(
            self.values(), sort_keys=True, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        digest = hashlib.sha256(b"rustflow/ordinary-typed-config/example/v1\0" + payload)
        return f"sha256:{digest.hexdigest()}"


def parse_snapshot(source):
    """Parse only ``CONFIG = {...}`` from text; never import or evaluate it."""
    bad_source = "configuration must be UTF-8 text up to 4096 bytes"
    try:
        if (
            type(source) is not str
            or len(source) > _SOURCE_BYTES
            or len(source.encode("utf-8")) > _SOURCE_BYTES
        ):
            raise ConfigError(bad_source)
    except UnicodeEncodeError:
        raise ConfigError(bad_source) from None
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # Parser warnings may quote source.
            tree = ast.parse(source, filename="<configuration>")
    except (SyntaxError, ValueError, RecursionError):
        raise ConfigError("invalid Python configuration syntax") from None
    if len(tree.body) != 1 or not isinstance(tree.body[0], ast.Assign):
        raise ConfigError("configuration needs exactly one CONFIG dictionary assignment")
    assignment = tree.body[0]
    if (
        len(assignment.targets) != 1
        or not isinstance(assignment.targets[0], ast.Name)
        or ast.get_source_segment(source, assignment.targets[0]) != "CONFIG"
        or not isinstance(assignment.value, ast.Dict)
    ):
        raise _error("configuration needs exactly one CONFIG dictionary assignment", assignment)

    values = {}
    for key, value in zip(assignment.value.keys, assignment.value.values, strict=True):
        if not (
            isinstance(key, ast.Constant) and type(key.value) is str and key.value in _FIELDS
        ):
            raise _error("unknown or nonliteral CONFIG field", key or value)
        name = key.value
        if name in values:
            raise _error(f"duplicate CONFIG.{name}", key)
        if isinstance(value, ast.Constant):
            literal = value.value
        elif (
            isinstance(value, ast.UnaryOp)
            and isinstance(value.op, ast.USub)
            and isinstance(value.operand, ast.Constant)
            and type(value.operand.value) is int
        ):
            literal = -value.operand.value
        else:
            raise _error(f"CONFIG.{name} requires a literal", value)
        _check_value(name, literal, value)
        values[name] = literal
    if missing := sorted(_FIELDS.keys() - values.keys()):
        raise _error(f"missing CONFIG fields: {', '.join(missing)}", assignment)
    return _Snapshot(**values)


def read_snapshot(path):
    with path.open("rb") as stream:
        raw = stream.read(_SOURCE_BYTES + 1)
    if len(raw) > _SOURCE_BYTES:
        raise ConfigError("configuration must be UTF-8 text up to 4096 bytes")
    try:
        source = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ConfigError("configuration must be UTF-8 text up to 4096 bytes") from None
    return parse_snapshot(source)


def lower(snapshot, consumer_source):
    """Append one producer to a trusted local Python task module.

    Stock local planning validates the complete module before dispatch, including
    collisions with the reserved ``configuration`` function. Only closed
    built-in values are rendered with Python literal escaping.
    """
    if type(snapshot) is not _Snapshot:
        raise ConfigError("expected a checked configuration snapshot")
    if type(consumer_source) is not str:
        raise ConfigError("expected trusted Python consumer source as text")
    return (
        f"{consumer_source}\n\n"
        f"# Nonsecret config identity: {snapshot.identity}\n"
        '@task(output_codec="json")\n'
        "def configuration():\n"
        f"    return {ascii(snapshot.values())}\n"
    )
