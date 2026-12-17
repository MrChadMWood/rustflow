"""Stock Python keyed-leaf declaration and retained row transport."""

import ast
from inspect import CO_GENERATOR
from types import CodeType

from . import _local_object
from .local import _digest, _identifier, _native_key, _parse_source, _plan, _positive_i64
from .local import _task_entries

_ROW_BYTES = 1024 * 1024
_ROW_INPUT = "keyed-row"
_ROW_CODEC = {"id": "json", "version": 1, "max_bytes": _ROW_BYTES}


def declaration(source, tasks, leaf):
    if not _identifier(leaf):
        raise ValueError("keyed_child must name a plain Python leaf function")
    if len(tasks) != 1:
        raise ValueError("keyed_child requires one ordinary JSON producer")
    producer = next(iter(tasks))
    codec = producer.get("output_codec", {})
    if (
        producer.keys() != {"name", "inputs", "output_codec"}
        or producer["inputs"]
        or codec.get("id") != "json"
        or codec["max_bytes"] > _ROW_BYTES
    ):
        raise ValueError("keyed_child requires a plain JSON producer bounded to 1 MiB")
    tree, code = _parse_source(source)
    function = next(
        (node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == leaf),
        None,
    )
    if function is None or function.decorator_list or any(
        isinstance(body, CodeType) and body.co_name == leaf and body.co_flags & CO_GENERATOR
        for body in code.co_consts
    ):
        raise ValueError("keyed_child must name a plain synchronous leaf function")
    args = function.args
    if args.posonlyargs or args.vararg or args.kwarg:
        raise ValueError("keyed_child arguments must accept exact keyword bindings")
    names = sorted(arg.arg for arg in (*args.args, *args.kwonlyargs))
    if len(names) > 64:
        raise ValueError("keyed_child supports at most 64 keyword arguments")
    return {"task": leaf, "inputs": names}


def is_row_request(message):
    object_io = message.get("object_io")
    return (
        type(object_io) is dict
        and type(object_io.get("inputs")) is dict
        and _ROW_INPUT in object_io["inputs"]
    )


def worker_request(message, stages):
    name = message["task"]
    object_io = message["object_io"]
    if (
        message.keys() != {"version", "source", "task", "inputs", "object_io"}
        or type(message["inputs"]) is not dict or message["inputs"]
        or object_io.keys() != {"inputs"}
        or object_io["inputs"].keys() != {_ROW_INPUT}
        or len(stages.fds) != 1
    ):
        raise ValueError("invalid keyed leaf request")
    code, tasks = _plan(message["source"])
    template = declaration(message["source"], _task_entries(tasks), name)
    handle = object_io["inputs"][_ROW_INPUT]
    _local_object.handle(handle, _ROW_CODEC, 0, stages.fds[0])
    row = _local_object.decode(handle, stages.open(0))
    stages.drop(0)
    if (
        type(row) is not dict or row.keys() != {"key", "inputs"}
        or type(row["key"]) is not str or type(row["inputs"]) is not dict
        or row["inputs"].keys() != set(template["inputs"])
    ):
        raise ValueError("retained row does not bind the exact keyed leaf")
    return code, name, row["inputs"], False, False


def check_report(keyed, tasks):
    if (
        type(keyed) is not dict
        or keyed.keys() != {
            "template_digest", "template_task", "producer_task", "producer_receipt", "children",
        }
        or not _digest(keyed["template_digest"])
        or not _identifier(keyed["template_task"])
        or not _identifier(keyed["producer_task"])
        or keyed["producer_task"] == keyed["template_task"]
    ):
        raise ValueError
    producer = keyed["producer_task"]
    receipt = keyed["producer_receipt"]
    if receipt is not None:
        _check_receipt(receipt, producer)
    root = tasks.get(producer)
    if (
        type(root) is not dict
        or (receipt is not None) != (root.get("status") == "succeeded")
        or (receipt is not None and "object" not in root)
    ):
        raise ValueError
    children = keyed["children"]
    if children is None:
        if tasks.keys() != {producer}:
            raise ValueError
        return set()
    if (
        receipt is None or type(children) is not dict or len(children) > 63
        or any(
            type(key) is not str or len(key.encode("utf-8")) > 256
            or type(task) is not str or not task.startswith("map-v1:") or not _digest(task[7:])
            for key, task in children.items()
        )
    ):
        raise ValueError
    identities = set(children.values())
    if len(identities) != len(children) or tasks.keys() != identities | {producer}:
        raise ValueError
    return identities


def _check_receipt(receipt, producer):
    if type(receipt) is not dict or receipt.keys() != {"completion"}:
        raise ValueError
    completion = receipt["completion"]
    if (
        type(completion) is not dict
        or completion.keys() != {"fence", "commit", "status", "outcome"}
        or completion["status"] != "Succeeded"
        or not _native_key(completion["commit"]) or not _digest(completion["outcome"])
    ):
        raise ValueError
    fence = completion["fence"]
    if (
        type(fence) is not dict
        or fence.keys() != {"deployment", "invocation", "worker_incarnation", "attempt", "epoch"}
        or not _native_key(fence["worker_incarnation"]) or not _native_key(fence["attempt"])
        or not _positive_i64(fence["epoch"])
    ):
        raise ValueError
    deployment = fence["deployment"]
    invocation = fence["invocation"]
    if (
        type(deployment) is not dict or deployment.keys() != {"namespace", "incarnation"}
        or not all(map(_native_key, deployment.values()))
        or type(invocation) is not dict or invocation.keys() != {"run", "revision", "task"}
        or invocation["run"] != "local-preview-v1" or not _digest(invocation["revision"])
        or invocation["task"] != producer
    ):
        raise ValueError
