"""Private mapped loader probe, never an execution route."""
import ast
import hashlib
import inspect
import json
from pathlib import Path
import sys
import types


def observation():
    if sys.implementation.name != "cpython" or not sys.flags.isolated or not sys.flags.no_site:
        raise ValueError("expected isolated CPython")
    with Path(sys.executable).open("rb") as executable:
        image = hashlib.file_digest(executable, "sha256").hexdigest()
    return {"abi": sys.implementation.cache_tag, "image": "sha256:" + image}


def resolve(request):
    source = request["source"]
    module, qualname = request["module"], request["qualname"]
    name, separator, wrapper = qualname.partition(".")
    if not separator or wrapper != "__wrapped__":
        raise ValueError("unsupported callable")
    filename = request["source_digest"]
    if module != "rustflow_captured" or filename != (
        "sha256:" + hashlib.sha256(source.encode()).hexdigest()
    ):
        raise ValueError("source identity")
    # Only the pinned SDK decorator and a literal context annotation can
    # run at definition time. No user expressions or imports are allowed.
    tree = ast.parse(source, filename)
    names = set()
    for node in tree.body:
        if (
            not isinstance(node, ast.FunctionDef) or node.name in names
            or len(node.decorator_list) != 1
            or not isinstance(node.decorator_list[0], ast.Name)
            or node.decorator_list[0].id != "task"
            or node.returns or getattr(node, "type_params", ())
            or node.args.defaults or any(item is not None for item in node.args.kw_defaults)
            or node.args.posonlyargs or node.args.vararg or node.args.kwarg
            or any(arg.annotation for arg in node.args.args)
            or any(arg.arg != "context" or not isinstance(arg.annotation, ast.Constant)
                   or arg.annotation.value != "TaskContext" for arg in node.args.kwonlyargs)
            or len(node.body) != 1 or not isinstance(node.body[0], ast.Return)
            or not isinstance(node.body[0].value, ast.Constant)
            or node.body[0].value.value is not None
        ):
            raise ValueError("unsupported mapped fixture source")
        names.add(node.name)
    authoring = request["authoring"].encode()
    if request["authoring_digest"] != "sha256:" + hashlib.sha256(authoring).hexdigest():
        raise ValueError("SDK identity")
    sdk = types.ModuleType("flow_sdk.authoring")
    exec(compile(authoring, sdk.__name__, "exec", dont_inherit=True), sdk.__dict__)
    namespace = {"__name__": module, "__builtins__": {}, "task": sdk.task}
    exec(compile(tree, filename, "exec", dont_inherit=True), namespace)
    declaration = namespace.get(name)
    if type(declaration) is not sdk.Task:
        raise ValueError("SDK declaration identity")
    function = declaration.__wrapped__
    if (
        type(function) is not types.FunctionType or function.__module__ != module
        or function.__qualname__ != name or function.__code__.co_filename != filename
        or tuple(inspect.signature(function).parameters) != ("x", "y", "context")
    ):
        raise ValueError("callable identity")
    inputs = request["inputs"]
    if (
        set(inputs) != {"x", "y"} or not isinstance(inputs["x"], list)
        or len(inputs["x"]) != 1 or type(inputs["x"][0]) is not str or inputs["y"] != []
    ):
        raise ValueError("input shape")
    inspect.signature(function).bind(context=None, **inputs)
    # No context is issued and the function body is not called.
    return {"module": function.__module__, "qualname": function.__qualname__ + ".__wrapped__"}


def main():
    observed = observation()
    if sys.argv[1:] == ["observe"]:
        print(json.dumps(observed))
    elif sys.argv[1:] == ["check"]:
        request = json.load(sys.stdin)
        if observed != request["observation"]:
            raise ValueError("environment identity")
        print(json.dumps(resolve(request)))
    else:
        raise ValueError("unknown probe mode")


if __name__ == "__main__":
    main()
