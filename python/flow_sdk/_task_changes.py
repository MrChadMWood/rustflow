"""Private static comparison of two plan sources, task by task.

The execution engine runs a linked rerun of an edited source. A task keeps
its parent's definition, and so may bind the parent's accepted result,
only when its own code is unchanged. This child compares the parent's
retained source with the new one without importing or executing either:

- a task's code is its top-level ``def`` with its decorators;
- every other byte of the module (imports, helpers, constants, comments
  between tasks) is shared by all tasks, so any change there changes them
  all;
- a task whose code names another task's function, or a module statement
  that names a task function, depends on that task's code too;
- a module-level asset role declaration (``Name = asset(...)``) or ``Uses``
  alias (``Name = Annotated[..., Uses(...)]``) on its own lines is not
  shared: only a task whose code names it, or every task when a shared
  statement names it, depends on it. A task that binds the asset by key
  has the roles in its inputs instead, which the engine compares itself;
- one function may back several tasks. Such a task's code is the
  function's definition and, in Python, its own ``Name =
  function.bind(...)`` or ``Name = task(...)(function)`` statement when
  that is on its own lines. An edit to the function changes every task it
  backs; an edit to one task's statement changes that task (and the tasks
  whose code names it).

The request is ``{"version": 1, "parent": SOURCE, "source": SOURCE,
"tasks": [NAME, ...]}``, with optional ``"functions": {NAME: FUNCTION}``
for each requested task that runs another name's function (the same in
both sources). The reply is one byte per requested task in request order:
``1`` when that task's code and the shared module bytes are byte-identical
in both sources, ``0`` otherwise. Every task is ``0`` when either source
cannot be split on line boundaries. No source text, task name or parser
error leaves this process; a malformed request exits with 2.
"""

import ast
import json
import sys
import warnings

from . import _structure

# Two plan sources (`plan_source_bytes` each) and their JSON escaping.
_REQUEST_LIMIT = 4 * 8 * 1024 * 1024 + 4096
_NAME_LIMIT = 100_000


class _Unsplittable(ValueError):
    """The source has no line-aligned task spans."""


def _referenced(nodes):
    return {
        node.id
        for top in nodes
        for node in ast.walk(top)
        if isinstance(node, ast.Name)
    }


def _declared(node):
    """The name a structural declaration statement binds, else ``None``."""
    if not (
        isinstance(node, ast.Assign) and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
    ):
        return None
    try:
        if (
            _structure.asset_declaration(node.value) is None
            and _structure.alias_declaration(node.value) is None
            and _structure.backing(node.value) is None
        ):
            return None
    except ValueError:
        return None
    return node.targets[0].id


def _own_lines(node, lines):
    """Whether ``node`` starts its first line and ends its last one."""
    tail = lines[node.end_lineno - 1][node.end_col_offset:].strip(b" \t\r\n\x0c")
    return node.col_offset == 0 and (not tail or tail.startswith(b"#"))


def _split(source, names):
    """`(shared, code, refs, shared_refs, declarations)`: the module bytes
    outside the named task definitions and structural declarations with one
    placeholder per task, each task's definition bytes, the names each
    task's code and the shared statements reference, and each structural
    declaration's bytes by the name it binds."""
    tree = ast.parse(source, filename="<plan source>")
    # The tokenizer ends a line at CRLF, CR or LF; AST columns count UTF-8 bytes.
    lines = source.encode("utf-8").splitlines(keepends=True)
    spans = {}
    declarations = {}
    rebound = set()
    shared_nodes = []
    for node in tree.body:
        declared = _declared(node)
        if declared in declarations:
            # A name bound twice stays shared: both statements are module bytes.
            shared_nodes.append(declarations.pop(declared))
            rebound.add(declared)
        elif (
            declared is not None and declared not in names | rebound
            and _own_lines(node, lines)
        ):
            declarations[declared] = node
            continue
        if not (
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name in names
        ):
            shared_nodes.append(node)
            continue
        if node.name in spans:
            raise _Unsplittable("a task function is defined twice")
        first = min([node.lineno, *(item.lineno for item in node.decorator_list)])
        if node.col_offset != 0 or any(item.col_offset != 1 for item in node.decorator_list):
            raise _Unsplittable("a task definition does not start its line")
        tail = lines[node.end_lineno - 1][node.end_col_offset:].strip(b" \t\r\n\x0c")
        if tail and not tail.startswith(b"#"):
            raise _Unsplittable("a task definition shares its last line")
        spans[node.name] = (first, node.end_lineno, node)
    if spans.keys() != names:
        raise _Unsplittable("a task has no top-level definition")
    for name, node in declarations.items():
        spans[name] = (node.lineno, node.end_lineno, node)
    ordered = sorted(spans.items(), key=lambda item: item[1][0])
    known = names | declarations.keys()
    shared, code, refs = [], {}, {}
    cursor = 1
    for name, (first, last, node) in ordered:
        if first < cursor:
            raise _Unsplittable("task definitions overlap")
        shared.extend(lines[cursor - 1:first - 1])
        shared.append(b"\0" + name.encode("utf-8") + b"\0\n")
        code[name] = b"".join(lines[first - 1:last])
        refs[name] = _referenced([node]) & known - {name}
        cursor = last + 1
    shared.extend(lines[cursor - 1:])
    return b"".join(shared), code, refs, _referenced(shared_nodes) & known


def unchanged(parent, source, names, functions=None):
    """Per name, whether its code and every shared module byte are equal.

    ``functions`` maps a task that runs another name's function to it.
    """
    names = list(names)
    functions = functions or {}
    wanted = {functions.get(name, name) for name in names}
    try:
        before = _split(parent, wanted)
        after = _split(source, wanted)
    except (_Unsplittable, SyntaxError, ValueError):
        return [False] * len(names)
    # The same placeholders in the same places: the same tasks and
    # declarations, and every other byte equal.
    if before[0] != after[0]:
        return [False] * len(names)
    changed = {name for name in before[1] if before[1][name] != after[1][name]}
    # Shared statements that call a task function, or read a declaration,
    # see its new code.
    if (after[3] | before[3]) & changed:
        return [False] * len(names)
    # A task that names a changed task's function, or a changed declaration,
    # changes with it.
    grew = True
    while grew:
        grew = False
        for name in before[1].keys() - changed:
            if after[2][name] & changed or before[2][name] & changed:
                changed.add(name)
                grew = True
    # A task backed by a function, declared by its own statement, has that
    # statement's span, which names the function; otherwise the function's.
    return [
        (name if name in before[1] and name not in wanted else functions.get(name, name))
        not in changed
        for name in names
    ]


def _request(raw):
    if len(raw) > _REQUEST_LIMIT:
        raise ValueError("request too large")
    message = json.loads(raw.decode("utf-8"))
    functions = message.get("functions", {}) if type(message) is dict else None
    if (
        type(message) is not dict
        or not {"version", "parent", "source", "tasks"} <= message.keys()
        <= {"version", "parent", "source", "tasks", "functions"}
        or type(functions) is not dict
        or not all(
            type(task) is str and type(function) is str and task.isidentifier()
            and function.isidentifier() and task != function and task in message["tasks"]
            for task, function in functions.items()
        )
        or type(message["version"]) is not int
        or message["version"] != 1
        or type(message["parent"]) is not str
        or type(message["source"]) is not str
        or type(message["tasks"]) is not list
        or len(message["tasks"]) > _NAME_LIMIT
        or not all(type(name) is str and name.isidentifier() for name in message["tasks"])
        or len(set(message["tasks"])) != len(message["tasks"])
    ):
        raise ValueError("invalid task-change request")
    return message


def main():
    try:
        message = _request(sys.stdin.buffer.read(_REQUEST_LIMIT + 1))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            verdict = unchanged(
                message["parent"], message["source"], message["tasks"],
                message.get("functions"),
            )
    except BaseException:
        return 2
    sys.stdout.buffer.write(bytes(b"1"[0] if same else b"0"[0] for same in verdict))
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
