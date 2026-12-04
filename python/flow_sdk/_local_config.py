"""Private typed-config authoring probe; not a stock local plan schema."""

import ast
from inspect import CO_GENERATOR
from types import CodeType

from .local import _encode, _identifier, _parse_source


# Exactly these references are provisionable for this worker. Source cannot
# redirect a binding to an arbitrary key in the worker's environment.
_FIELDS = {
    "batch_size": ("i64", "RUSTFLOW_CONFIG_BATCH_SIZE"),
    "token": ("secret_utf8", "RUSTFLOW_SECRET_CONFIG_TOKEN"),
}


def _lower(source):
    """Return ordinary task code and exact reference metadata, without reading env."""
    invalid = ValueError("invalid typed config declaration")
    try:
        tree, code = _parse_source(source)
    except (ValueError, RecursionError):
        raise invalid from None
    if len(tree.body) != 2:
        raise invalid
    imported, function = tree.body
    if not (
        isinstance(imported, ast.ImportFrom)
        and imported.module == "flow_sdk.local"
        and imported.level == 0
        and [(item.name, item.asname) for item in imported.names] == [("task", None)]
        and isinstance(function, ast.FunctionDef)
        and _identifier(function.name)
        and function.name not in {"task", "__name__", "__builtins__"}
        and len(function.decorator_list) == 1
        and isinstance(function.decorator_list[0], ast.Name)
        and function.decorator_list[0].id == "task"
        and function.returns is None
        and not getattr(function, "type_params", ())
    ):
        raise invalid
    args = function.args
    if (
        args.posonlyargs or args.args or args.vararg or args.kwarg
        or any(default is not None for default in args.kw_defaults)
        or {arg.arg for arg in args.kwonlyargs} != _FIELDS.keys()
        or any(
            isinstance(body, CodeType) and body.co_flags & CO_GENERATOR
            for body in code.co_consts
        )
    ):
        raise invalid
    references = {}
    for arg in args.kwonlyargs:
        annotation = arg.annotation
        if not (
            isinstance(annotation, ast.Tuple)
            and all(isinstance(item, ast.Constant) for item in annotation.elts)
            and tuple(item.value for item in annotation.elts) == _FIELDS[arg.arg]
        ):
            raise invalid
        kind, reference = _FIELDS[arg.arg]
        references[arg.arg] = {"type": kind, "env": reference}
    return code, function.name, references


def _encode_plan(source):
    _, task, references = _lower(source)
    return _encode({"version": 1, "source": source, "task": task, "config": references})
