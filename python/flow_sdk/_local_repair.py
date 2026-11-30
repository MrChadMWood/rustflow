"""Private static verifier for one local task body, not a behavior equivalence check."""

import ast
import io
import json
from inspect import CO_GENERATOR
import sys
import tokenize
from types import CodeType
import warnings

from .local import _WIRE_LIMIT, _decode, _identifier, _plan, _task_entries, _version_one


def _body_parts(source, name):
    tree = ast.parse(source, filename="<local source>")
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == name
    )
    first = function.body[0]
    # Python AST columns count UTF-8 bytes, not string characters. Split only
    # on physical LF, not on Unicode separators permitted in strings/comments.
    data = source.encode("utf-8")
    if b"\r" in data:
        without_crlf = data.replace(b"\r\n", b"")
        if b"\r" in without_crlf or b"\n" in without_crlf:
            raise ValueError("ambiguous newline convention")
    lines = data.split(b"\n")

    # A greater line number alone would also accept `def f(): \\` followed
    # by a statement. Require a genuine logical newline and then a suite indent.
    tokens = tokenize.generate_tokens(io.StringIO(source, newline=None).readline)
    header_start = (function.lineno, function.col_offset)
    for token in tokens:
        if token.start == header_start and token.string == "def":
            break
    else:
        raise ValueError("missing task header")
    layout = (
        token for token in tokens if token.type not in (tokenize.COMMENT, tokenize.NL)
    )
    for newline in layout:
        if newline.type == tokenize.NEWLINE:
            break
    else:
        raise ValueError("missing task header newline")
    indent = next(layout)
    if (
        newline.start[0] >= first.lineno
        or indent.type != tokenize.INDENT
        or indent.end != (first.lineno, first.col_offset)
    ):
        raise ValueError("task suite must start on its own line")

    end_line = newline.start[0]
    for statement in function.body:
        start_line, start_col = statement.lineno, statement.col_offset
        leading = lines[start_line - 1][:start_col]
        if start_line <= end_line or leading.strip(b" \t"):
            raise ValueError("statement starts on a shared line")
        end_line, end_col = statement.end_lineno, statement.end_col_offset
        tail = lines[end_line - 1][end_col:].lstrip(b" \t")
        if tail not in (b"", b"\r") and not tail.startswith(b"#"):
            raise ValueError("statement ends on a shared or continued line")

    start = sum(len(line) + 1 for line in lines[: first.lineno - 1])
    end = sum(len(line) + 1 for line in lines[: end_line - 1]) + end_col
    # Check the parsed structure separately. Locations may shift as the task
    # grows or shrinks; all non-location AST fields outside its body must hold.
    function.body = []
    return data[:start], data[start:end], data[end:], ast.dump(tree)


def _verify(raw):
    message = _decode(raw)
    if not _version_one(message) or message.keys() != {
        "version",
        "original",
        "repaired",
        "task",
        "tasks",
    }:
        raise ValueError("invalid repair request")
    original, repaired, name = message["original"], message["repaired"], message["task"]
    if not _identifier(name):
        raise ValueError("invalid task name")
    original_code, original_tasks = _plan(original)
    repaired_code, repaired_tasks = _plan(repaired)
    if name not in original_tasks or original_tasks != repaired_tasks:
        raise ValueError("repair must preserve task declarations")
    expected = sorted(_task_entries(original_tasks), key=lambda task: task["name"])
    # JSON comparison distinguishes a boolean from an integer even though
    # Python equality does not. Rust supplies canonical task ordering.
    if json.dumps(message["tasks"], sort_keys=True) != json.dumps(
        expected, sort_keys=True
    ):
        raise ValueError("repair requires the exact original task declarations")
    for module in (original_code, repaired_code):
        body = next(
            code
            for code in module.co_consts
            if isinstance(code, CodeType) and code.co_name == name
        )
        if body.co_flags & CO_GENERATOR:
            raise ValueError("repair does not support generator tasks")

    before, body, after, structure = _body_parts(original, name)
    new_before, new_body, new_after, new_structure = _body_parts(repaired, name)
    if (
        before != new_before
        or after != new_after
        or structure != new_structure
        or body == new_body
    ):
        raise ValueError("repair must change only the named task body")


def main():
    try:
        # None of the proposed source executes. Never emit source or parser errors.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            _verify(sys.stdin.buffer.read(_WIRE_LIMIT + 1))
        sys.stdout.buffer.write(b"OK")
        sys.stdout.buffer.flush()
    except BaseException:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
