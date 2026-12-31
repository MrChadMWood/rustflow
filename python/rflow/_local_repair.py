"""Private static verifier for selected local task bodies, not behavior equivalence."""

import ast
import io
import json
from inspect import CO_GENERATOR
import sys
import tokenize
from types import CodeType
import warnings

from .local import (
    _ast_shape,
    _FRAME_LIMIT,
    _TASK_LIMIT,
    _check_linked_object_tasks,
    _completed_empty_producer,
    _decode,
    _has_objects,
    _identifier,
    _mixed_producer,
    _pinned_codec_modules,
    _codec_origins,
    _plan,
    _reject_all_done,
    _reject_deadlines,
    _reject_extended_retry,
    _reject_objects,
    _reject_subsettable,
    _semantic_yield_producer,
    _subset_pair_producer,
    _subset_producer,
    _task_entries,
    _version_one,
)


class ContractChange(ValueError):
    """The edit changes a declaration or input/output contract, not only a body."""


# Fixed replies: no source text, task name or parser error leaves this process.
ACCEPTED = b"OK"
CONTRACT_CHANGED = b"CONTRACT"


def _suite_span(function, tokens, lines, offsets):
    first = function.body[0]
    # A greater line number alone would also accept `def f(): \\` followed
    # by a statement. Require a genuine logical newline and then a suite indent.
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

    return offsets[first.lineno - 1], offsets[end_line - 1] + end_col


def _module_parts(source, names):
    tree = ast.parse(source, filename="<local source>")
    # Python AST columns count UTF-8 bytes, not string characters. Split only
    # on physical LF, not on Unicode separators permitted in strings/comments.
    data = source.encode("utf-8")
    if b"\r" in data:
        without_crlf = data.replace(b"\r\n", b"")
        if b"\r" in without_crlf or b"\n" in without_crlf:
            raise ValueError("ambiguous newline convention")
    lines = data.split(b"\n")
    offsets = [0]
    for line in lines[:-1]:
        offsets.append(offsets[-1] + len(line) + 1)

    tokens = tokenize.generate_tokens(io.StringIO(source, newline=None).readline)
    chunks = []
    bodies = {}
    cursor = 0
    for function in tree.body:
        if not isinstance(function, ast.FunctionDef) or function.name not in names:
            continue
        start, end = _suite_span(function, tokens, lines, offsets)
        if not cursor <= start < end <= len(data):
            raise ValueError("invalid or overlapping task suite spans")
        chunks.append(data[cursor:start])
        bodies[function.name] = data[start:end]
        cursor = end
        function.body = []
    chunks.append(data[cursor:])
    if bodies.keys() != names:
        raise ValueError("missing task suite")
    # Check AST structure separately, ignoring locations that move as suites
    # grow or shrink. Keep chunks separate so bytes cannot move across holes.
    return chunks, bodies, _ast_shape(tree)


def _stated_where(entries):
    """``entries`` with each binding's ``uses_origin`` "yaml" read as "python".

    A lowered YAML source states the manifest's uses in its ``@task(bind=)``,
    which the plain module grammar reads as stated in Python; the origin is
    provenance for display, not a declaration that changes what runs.
    """
    if type(entries) is not list:
        return entries
    result = []
    for entry in entries:
        bind = entry.get("bind") if type(entry) is dict else None
        if type(bind) is dict:
            entry = dict(entry, bind={
                parameter: dict(binding, uses_origin="python")
                if type(binding) is dict and binding.get("uses_origin") == "yaml" else binding
                for parameter, binding in bind.items()
            })
        result.append(entry)
    return result


def _check_declarations(entries, tasks):
    expected = sorted(_task_entries(tasks), key=lambda task: task["name"])
    # Unlike Python equality, JSON comparison distinguishes bool from int.
    # A YAML manifest lists tasks in its own order.
    if type(entries) is list and all(type(entry) is dict for entry in entries):
        entries = sorted(entries, key=lambda task: str(task.get("name")))
    if json.dumps(_stated_where(entries), sort_keys=True) != json.dumps(
        _stated_where(expected), sort_keys=True,
    ):
        raise ValueError("exact source declarations required")


def _verify(raw):
    message = _decode(raw)
    if not _version_one(message):
        raise ValueError("invalid static request")
    # The plan declares module-level code, which only the execution engine
    # admits: check the source with the same open module grammar.
    open_scope = message.pop("open_scope", False)
    # The SDK lowered the plan for the execution engine (its frame names
    # code), where declaring assets records them.
    engine = message.pop("engine", False)
    if type(open_scope) is not bool or type(engine) is not bool:
        raise ValueError("invalid static request")
    static_fields = {"version", "original", "tasks"}
    if message.keys() in (
        static_fields,
        static_fields | {"requested_asset"},
        static_fields | {"requested_assets"},
        static_fields | {"completed_empty"},
        static_fields | {"empty_asset"},
        static_fields | {"codec_origins"},
        static_fields | {"keyed_child"},
    ):
        parameter = next(iter(message.keys() - static_fields), None)
        subset_parameter = parameter if parameter in ("requested_asset", "requested_assets") else None
        expected = message["tasks"]
        semantic_yield = parameter is None and type(expected) is list and any(
            type(entry) is dict and "semantic_yield" in entry for entry in expected
        )
        _, tasks = _plan(
            message["original"], subset_parameter=subset_parameter,
            # A checkpoint declaration runs on the execution engine (and,
            # for an object consumer, on the codec-origins route).
            allow_deferral=parameter in (None, "codec_origins"),
            allow_semantic_yield=semantic_yield,
            open_scope_out=[] if open_scope else None, engine=engine,
        )
        if semantic_yield and not engine:
            _semantic_yield_producer(_task_entries(tasks))
        if parameter not in (None, "codec_origins", "keyed_child"):
            _reject_objects(tasks.values())
            _reject_deadlines(tasks.values())
            _reject_all_done(tasks.values())
            _reject_extended_retry(tasks.values())
        if parameter == "requested_assets":
            _subset_pair_producer(_task_entries(tasks), message[parameter])
        elif parameter == "requested_asset":
            _subset_producer(_task_entries(tasks), message["requested_asset"])
        elif parameter == "completed_empty":
            if message["completed_empty"] is not True:
                raise ValueError("invalid completed-empty static request")
            _completed_empty_producer(_task_entries(tasks))
        elif parameter == "empty_asset":
            _mixed_producer(_task_entries(tasks), message[parameter])
        else:
            _reject_subsettable(tasks.values())
        _check_declarations(message["tasks"], tasks)
        if parameter == "keyed_child":
            from ._local_keyed import declaration

            template = message["keyed_child"]
            if type(template) is not dict or template != declaration(
                message["original"], _task_entries(tasks), template.get("task"),
            ):
                raise ValueError("exact keyed leaf declaration required")
        if parameter == "codec_origins":
            modules = _pinned_codec_modules(_task_entries(tasks))
            if not modules or _codec_origins(modules) != message[parameter]:
                raise ValueError("exact installed custom codec origins required")
        return
    if open_scope or message.keys() != {
        "version",
        "original",
        "repaired",
        "repair_tasks",
        "tasks",
    }:
        raise ValueError("invalid repair request")
    names = message["repair_tasks"]
    if (
        type(names) is not list
        or not 1 <= len(names) <= _TASK_LIMIT
        or not all(_identifier(name) for name in names)
        or names != sorted(set(names))
    ):
        raise ValueError("invalid repair task selection")
    names = set(names)
    original, repaired = message["original"], message["repaired"]
    original_code, original_tasks = _plan(original)
    repaired_code, repaired_tasks = _plan(repaired)
    entries = _task_entries(original_tasks)
    if _has_objects(entries):
        _check_linked_object_tasks(entries, json_only=True)
    _reject_deadlines(original_tasks.values())
    _reject_deadlines(repaired_tasks.values())
    _reject_all_done(original_tasks.values())
    _reject_all_done(repaired_tasks.values())
    _reject_extended_retry(original_tasks.values())
    _reject_extended_retry(repaired_tasks.values())
    _reject_subsettable(original_tasks.values())
    _reject_subsettable(repaired_tasks.values())
    if not names <= original_tasks.keys():
        raise ValueError("repair must preserve task declarations")
    _check_declarations(message["tasks"], original_tasks)
    if original_tasks != repaired_tasks:
        raise ContractChange("repair must preserve task declarations")
    for module in (original_code, repaired_code):
        for body in module.co_consts:
            if (
                isinstance(body, CodeType)
                and body.co_name in names
                and body.co_flags & CO_GENERATOR
            ):
                raise ValueError("repair does not support generator tasks")

    chunks, bodies, structure = _module_parts(original, names)
    new_chunks, new_bodies, new_structure = _module_parts(repaired, names)
    if (
        chunks != new_chunks
        or structure != new_structure
        or any(bodies[name] == new_bodies[name] for name in names)
    ):
        raise ValueError("repair must change exactly the named task bodies")


def main():
    try:
        # None of the proposed source executes. Never emit source or parser errors.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            # A run's declaration check carries the whole plan (source and
            # every task), so it is bounded by the run frame, not one wire
            # message; `_decode` refuses anything longer.
            _verify(sys.stdin.buffer.read(_FRAME_LIMIT + 1))
        reply = ACCEPTED
    except ContractChange:
        reply = CONTRACT_CHANGED
    except BaseException:
        return 2
    sys.stdout.buffer.write(reply)
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
