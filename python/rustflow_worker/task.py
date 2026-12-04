"""Native-digest-bound execution code, loaded only after EXECUTE_PERMISSION."""

import hashlib
import importlib
import io
import json
import struct
import sys
import tokenize
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .bootstrap import canonical, exact, message_id, require, text
    from .sdk_handle import load_sdk_handle
    from .values import decode_value, code_digest


def _require_layout_source(source):
    """Reject byte-decoder inputs before erasing comments or growing AST/tokens.

    Match native's conservative physical-line rule, not Unicode compilation:
    coding: or coding= anywhere in a comment line excludes V2, even beyond the
    first two lines. Scan borrowed string indices without splitting/copying it.
    """
    start = 0
    for end in range(len(source) + 1):
        if end != len(source) and source[end] not in "\r\n":
            continue
        first = start
        while first < end and source[first] in " \t\f\ufeff":
            first += 1
        if first < end and source[first] == "#":
            if (
                source.find("coding:", first, end) >= 0
                or source.find("coding=", first, end) >= 0
            ):
                raise ValueError("BOOTSTRAP_PROTOCOL_REJECTED")
        start = end + 1


def execute_task(channel, binding, task, permission):
    from contextlib import ExitStack

    with ExitStack() as resources:
        return _execute_task(channel, binding, task, permission, resources)


def _failure_metadata(error, callable_code, source_id, private):
    """Never inspect exception text, names, notes, causes, locals or repr hooks."""
    null = {"tag": "null"}
    fields = dict(
        kind=text(
            "PRIVATE_EXCEPTION_SUPPRESSED" if private else "TASK_CONTRACT_FAILURE"
        ),
        exception_type=null,
        captured_source_id=null,
        source_line=null,
    )
    if private:
        return {"tag": "map", "entries": fields}
    frame = BaseException.__dict__["__traceback__"].__get__(error, BaseException)
    line = None
    while frame is not None:
        if frame.tb_frame.f_code is callable_code:
            line = frame.tb_lineno
        frame = frame.tb_next
    if line is not None and 0 < line <= 2**32 - 1:
        name = "USER_EXCEPTION"
        for exception_type, label in (
            (AssertionError, "AssertionError"),
            (AttributeError, "AttributeError"),
            (ImportError, "ImportError"),
            (IndexError, "IndexError"),
            (KeyError, "KeyError"),
            (NameError, "NameError"),
            (OSError, "OSError"),
            (RuntimeError, "RuntimeError"),
            (TypeError, "TypeError"),
            (ValueError, "ValueError"),
            (ZeroDivisionError, "ZeroDivisionError"),
        ):
            if type(error) is exception_type:
                name = label
                break
        fields.update(
            kind=text("USER_EXCEPTION"),
            exception_type=text(name),
            captured_source_id=text(source_id),
            source_line={"tag": "int", "decimal": str(line)},
        )
    return {"tag": "map", "entries": fields}


def _verify_task_source(task):
    import ast

    raw = task["source_utf8"].encode("utf-8")
    record = task["source_record"]
    exact(record, {"schema_version", "record_type", "record_id", "payload"})
    require(
        record["schema_version"] == 1 and record["record_type"] == "source_snapshot"
    )
    source = record["payload"]
    exact(
        source,
        {
            "language",
            "encoding",
            "original_digest",
            "byte_count",
            "capture_policy_id",
            "source_blob",
        },
    )
    require(source["language"] == "python" and source["encoding"] == "UTF-8")
    digest = "sha256:" + hashlib.sha256(raw).hexdigest()
    require(
        source["source_blob"] == digest
        and source["original_digest"] == digest
        and source["byte_count"] == str(len(raw))
    )
    canonical_source = canonical(source)
    domain = b"source_snapshot"
    preimage = (
        b"localflow\0"
        + struct.pack(">HH", 1, len(domain))
        + domain
        + struct.pack(">Q", len(canonical_source))
        + canonical_source
    )
    require(
        record["record_id"]
        == "source_snapshot:sha256:" + hashlib.sha256(preimage).hexdigest()
    )
    tree = ast.parse(task["source_utf8"], filename=record["record_id"], mode="exec")
    kind, ast_digest = code_digest(tree, task["source_utf8"])
    descriptor = task["implementation_descriptor"]
    if descriptor["kind"] in (
        "PYTHON_PREPARED_MODULE_CLOSURE_V1",
        "PYTHON_PREPARED_MODULE_LAYOUT_V2",
    ):
        exact(
            descriptor,
            {"kind", "version", "interpreter_identity", "closure_digest", "callables"},
        )
        layout = descriptor["kind"] == "PYTHON_PREPARED_MODULE_LAYOUT_V2"
        require(
            type(descriptor["version"]) is int
            and descriptor["version"] == (2 if layout else 1)
        )
        require(task["source_utf8"].startswith("# rustflow-prepared-python/1\n# "))
        manifest_line, entry = task["source_utf8"].split("\n", 2)[1:]
        require(
            entry.startswith(
                "# rustflow-semantic-module-layout/2\n"
                if layout
                else "# rustflow-semantic-module-identity/1\n"
            )
        )
        manifest = json.loads(manifest_line[2:])
        semantic_modules = []
        callables = []
        for member in manifest["modules"]:
            raw_module = member["source"].encode("utf-8")
            require(
                member["digest"] == "sha256:" + hashlib.sha256(raw_module).hexdigest()
            )
            if layout:
                _require_layout_source(member["source"])
            module_tree = ast.parse(member["source"], mode="exec")
            if layout:
                rows = {}
                ignored = {
                    tokenize.ENCODING,
                    tokenize.ENDMARKER,
                    tokenize.INDENT,
                    tokenize.DEDENT,
                    tokenize.NEWLINE,
                    tokenize.NL,
                    tokenize.COMMENT,
                }
                for token in tokenize.generate_tokens(
                    io.StringIO(member["source"]).readline
                ):
                    if token.type in ignored:
                        continue
                    require(token.start[0] == token.end[0])
                    row = token.start[0]
                    if row not in rows:
                        indent = len(token.line) - len(token.line.lstrip(" "))
                        rows[row] = [indent, []]
                    rows[row][1].append(token.string)
                semantic_modules.append(
                    dict(
                        name=member["name"],
                        package=member["package"],
                        lines=list(rows.values()),
                    )
                )
            for name in sorted(
                node.name
                for node in module_tree.body
                if isinstance(node, ast.FunctionDef)
            ):
                callables.append(
                    {"module": member["name"], "qualname": name + ".__wrapped__"}
                )
        require(descriptor["callables"] == callables and task["callable"] in callables)
        closure = (
            dict(schema_version=2, python=manifest["python"], modules=semantic_modules)
            if layout
            else manifest
        )
        require(
            descriptor["closure_digest"]
            == "sha256:" + hashlib.sha256(canonical(closure)).hexdigest()
        )
    else:
        exact(descriptor, {"kind", "interpreter_identity", "ast_digest"})
        require(descriptor["kind"] == kind and descriptor["ast_digest"] == ast_digest)
    body = canonical(descriptor)
    preimage = (
        b"localflow\0"
        + struct.pack(">HH", 1, 11)
        + b"fingerprint"
        + struct.pack(">Q", len(body))
        + body
    )
    require(
        task["implementation_identity"]
        == "fingerprint:sha256:" + hashlib.sha256(preimage).hexdigest()
    )
    return tree


def _task_selector(selector, sdk):
    exact(selector, {"module", "qualname"})
    name = selector["qualname"]
    require(type(name) is str)
    decorated = name.endswith(".__wrapped__")
    name = name[:-12] if decorated else name
    require(not decorated or sdk is not None)
    require(type(selector["module"]) is str and name.isascii() and name.isidentifier())
    return name, decorated


def _load_captured_task_module(tree, source_id, before_eval=None):
    import types

    module = types.ModuleType("rustflow_captured")
    module.__file__ = source_id
    sys.modules[module.__name__] = module
    code = compile(tree, source_id, "exec", dont_inherit=True)
    if before_eval is not None:
        before_eval()
    exec(code, module.__dict__)
    return module


def _resolve_task_callable(selected_module, name, decorated, sdk, source_id, prepared):
    import types

    require(selected_module == "rustflow_captured" or selected_module in prepared)
    module = sys.modules.get(selected_module)
    if module is None and selected_module in prepared:
        # Resolve only an already-authorized prepared module. The exact
        # archive/loader/code-origin checks still apply.
        module = importlib.import_module(selected_module)
    require(module is not None)
    declaration = module.__dict__.get(name)
    if decorated:
        require(type(declaration) is sdk.Task)
    function = declaration.__wrapped__ if decorated else declaration
    require(
        isinstance(function, types.FunctionType)
        and function.__module__ == module.__name__
        and function.__qualname__ == name
    )
    if selected_module == "rustflow_captured":
        require(function.__code__.co_filename == source_id)
    else:
        import zipimport

        require(
            module.__spec__ is not None
            and isinstance(module.__loader__, zipimport.zipimporter)
            and module.__loader__.archive == prepared[selected_module]
            and function.__code__.co_filename == module.__spec__.origin
        )
    return module, function


def _resolve_native_producer(channel, binding, task, permission):
    import os
    import sysconfig
    import time

    staged = "native_outputs" in task
    consuming = "native_input" in task
    exact(task, {
        "source_record", "source_utf8", "implementation_identity",
        "implementation_descriptor", "callable", "authoring", "native_resolve",
        "interpreter_abi",
    } | ({"native_outputs", "output_fds"} if staged else set())
      | ({"native_input", "input_fd"} if consuming else set()))
    expected = task["native_resolve"]
    exact(expected, {"fence", "origin_digest"})
    fence = permission["fence"]
    exact(fence, {"deployment", "invocation", "worker_incarnation", "attempt", "epoch"})
    exact(fence["deployment"], {"namespace", "incarnation"})
    exact(fence["invocation"], {"run", "revision", "task"})
    revision = "sha256:" + hashlib.sha256(canonical(permission["origin_pin"])).hexdigest()
    require(
        fence == expected["fence"]
        and type(fence["epoch"]) is int and fence["epoch"] == 1
        and binding["attempt_id"] == "attempt:r128:" + fence["attempt"]
        and binding["incarnation"] == "incarnation:r128:" + fence["deployment"]["incarnation"]
        and binding["task_path"] == fence["invocation"]["task"]
        and expected["origin_digest"] == fence["invocation"]["revision"] == revision
    )
    fmt, origin = permission["origin_pin"]
    require(fmt == "rustflow/native-sdk-named-origin/v1")
    role = "consumer" if consuming else "producer"
    selected = origin[role]
    edge = origin["edge"]
    selector = task["callable"]
    require(
        edge[role] == fence["invocation"]["task"]
        and edge["consumer"] != edge["producer"]
        and selector == {"module": selected["module"], "qualname": selected["qualname"]}
        and selector == {
            "module": "rustflow_captured",
            "qualname": binding["task_path"] + ".__wrapped__",
        }
    )
    loader = origin["loader"]
    record = task["source_record"]
    _, sdk_description = task["authoring"]
    require(
        record["record_id"] == loader["source_snapshot_id"]
        and record["payload"]["original_digest"] == loader["source_digest"]
        and record["payload"]["byte_count"] == loader["source_bytes"]
        and task["implementation_identity"] == origin["implementation_identity"]
        and task["implementation_descriptor"]["kind"] == "PYTHON_AST_V1"
        and task["implementation_descriptor"]["interpreter_identity"] == loader["interpreter_identity"]
        and sdk_description["sha256"] == loader["sdk"]["digest"]
        and str(sdk_description["size_bytes"]) == loader["sdk"]["size_bytes"]
        and sys.implementation.name == "cpython"
        and sysconfig.get_config_var("SOABI") == task["interpreter_abi"] == loader["abi"]
    )
    with open("/proc/self/exe", "rb") as image:
        require("sha256:" + hashlib.file_digest(image, "sha256").hexdigest() == loader["interpreter_digest"])
    tree = _verify_task_source(task)
    codecs = {"result": selected["codec"]} if consuming else selected["slots"]
    kwargs = {}
    if consuming:
        argument = task["native_input"]
        exact(argument, {"parameter", "slot", "sha256", "handle", "commit", "outcome"})
        require(argument == permission["input"] and argument["parameter"] == edge["parameter"]
                and argument["slot"] == edge["slot"])
        fd = task["input_fd"]
        handle(argument["handle"], origin["producer"]["slots"][edge["slot"]], 0, fd)
        with os.fdopen(fd, "rb", buffering=0) as source:
            require("sha256:" + hashlib.file_digest(source, "sha256").hexdigest() == argument["sha256"])
            source.seek(0)
            kwargs[edge["parameter"]] = decode(argument["handle"], source)
    if staged:
        outputs = task["native_outputs"]
        require(outputs == permission["outputs"] and outputs.keys() == codecs.keys())
        for index, (name, fd) in enumerate(zip(sorted(outputs), task["output_fds"], strict=True)):
            stage = outputs[name]
            exact(stage, {"handle", "identity"})
            handle(stage["handle"], codecs[name], index, fd, output=True)
            info = os.fstat(fd)
            require(stage["identity"] == [str(info.st_dev), str(info.st_ino)])
            require(os.lseek(fd, 0, os.SEEK_CUR) == 0)
    lease = permission["lease_until_ms"]
    def live():
        require(type(lease) is int and time.time_ns() // 1_000_000 < lease)

    live()
    with load_sdk_handle(task["authoring"]).install("worker") as sdk:
        name, decorated = _task_selector(selector, sdk)
        require(decorated)
        source_id = record["record_id"]
        try:
            module = _load_captured_task_module(tree, source_id, live)
            _, function = _resolve_task_callable(selector["module"], name, decorated, sdk, source_id, {})
            declaration = module.__dict__[name]
            require(
                list(declaration.signature.parameters) == list(kwargs)
                and set(declaration.outputs) == set(codecs)
                and all(output.codec == "json" and not output.optional
                        for output in declaration.outputs.values())
            )
            if staged:
                live()
                returned = function(**kwargs)
                if consuming:
                    returned = {"result": returned}
                require(type(returned) is dict and returned.keys() == outputs.keys())
                slots = []
                for slot, fd in zip(sorted(outputs), task["output_fds"], strict=True):
                    length = encode(outputs[slot]["handle"], os.fdopen(fd, "wb", buffering=0), returned[slot])
                    require(type(length) is int and length > 0)
                    slots.append({"tag": "map", "entries": {
                        "name": text(slot), "size": {"tag": "int", "decimal": str(length)},
                    }})
                channel.send(dict(
                    binding, major=1, minor=0, type="COMPLETION_PROPOSED", sequence="1",
                    message_id=message_id(binding["channel_id"], "WORKER_TO_PARENT", 1),
                    payload={"tag": "map", "entries": {
                        "outcome": text("SUCCEEDED"), "output_slots": {"tag": "list", "items": slots},
                        "effect_intent_ids": {"tag": "list", "items": []},
                        "diagnostic_id": {"tag": "null"},
                    }},
                ))
        except BaseException:
            raise ValueError("NATIVE_PRODUCER_RESOLUTION_REFUSED") from None


def _execute_task(channel, binding, task, permission, resources):
    exact(
        task,
        {
            "source_record",
            "source_utf8",
            "implementation_identity",
            "implementation_descriptor",
            "callable",
            "input_bindings",
            "configuration",
            "permission",
        }
        | (
            {"authoring", "declared_outputs", "runtime_context"}
            if "authoring" in task
            else set()
        )
        | ({"file_outputs"} if "file_outputs" in task else set())
        | ({"file_inputs"} if "file_inputs" in task else set())
        | ({"secret_bindings"} if "secret_bindings" in task else set())
        | ({"result_reporting"} if "result_reporting" in task else set())
        | ({"prepared_archive"} if "prepared_archive" in task else set()),
    )
    result_reporting = task.get("result_reporting", "RESTRICTIVE_V1")
    require(result_reporting in ("RESTRICTIVE_V1", "TRUSTED_PYTHON_V1"))
    sdk: Any = None
    if "authoring" in task:
        sdk = resources.enter_context(
            load_sdk_handle(task["authoring"]).install("worker")
        )
    tree = _verify_task_source(task)
    record = task["source_record"]
    name, decorated = _task_selector(task["callable"], sdk)
    require(
        task["input_bindings"] == permission["input_bindings"]
        and task["input_bindings"]["tag"] == "map"
    )
    kwargs = decode_value(task["input_bindings"])
    require("context" not in kwargs and all(key.isidentifier() for key in kwargs))
    context = dict(binding, configuration=decode_value(task["configuration"]))
    runtime = None
    if decorated:
        fields = task["runtime_context"]
        exact(
            fields,
            {
                "run_id",
                "attempt_id",
                "segment_id",
                "task_path",
                "configuration",
                "invocation_kind",
                "mapped_key",
                "partition_key",
                "logical_interval",
            },
        )
        for field in ("run_id", "attempt_id", "segment_id", "task_path"):
            require(
                fields[field] == {"presence": "PRESENT", "value": text(binding[field])}
            )
        require(
            fields["configuration"]
            == {"presence": "PRESENT", "value": task["configuration"]}
        )
        require(
            fields["invocation_kind"]
            == {"presence": "PRESENT", "value": text("MANUAL")}
        )
        for field in ("mapped_key", "logical_interval"):
            require(fields[field] == {"presence": "ABSENT"})
        if "partition_key" in permission:
            require(permission["partition_key"]["tag"] == "map")
            require(
                fields["partition_key"]
                == {"presence": "PRESENT", "value": permission["partition_key"]}
            )
        else:
            require(fields["partition_key"] == {"presence": "ABSENT"})
        runtime = {
            name: dict(
                presence=item["presence"],
                **(
                    {"value": decode_value(item["value"])}
                    if item["presence"] == "PRESENT"
                    else {}
                ),
            )
            for name, item in fields.items()
        }
    secrets = {}

    class Secret:
        __slots__ = ("_bytes",)

        def __init__(self, text):
            self._bytes = bytearray(text.encode("utf-8"))

        def __repr__(self):
            return "<secret>"

        def reveal_text(self):
            require(bool(self._bytes))
            return self._bytes.decode("utf-8")

        def close(self):
            self._bytes[:] = b"\x00" * len(self._bytes)
            self._bytes.clear()

    if "secret_bindings" in task:
        require(
            decorated
            and type(task["secret_bindings"]) is dict
            and bool(task["secret_bindings"])
        )
        frame = channel.receive()
        exact(frame, {"kind", "binding", "permit_id", "references", "values"})
        require(
            frame["kind"] == "SECRET_INPUTS"
            and frame["binding"] == binding
            and frame["permit_id"] == permission["committed_permit_id"]
        )
        require(
            frame["references"] == task["secret_bindings"]
            and type(frame["values"]) is dict
            and set(frame["values"]) == set(task["secret_bindings"])
        )
        for key, reference in task["secret_bindings"].items():
            exact(reference, {"reference_id", "capability_scope"})
            require(
                key not in kwargs
                and key != "context"
                and key.isidentifier()
                and type(frame["values"][key]) is str
                and bool(frame["values"][key])
            )
            secrets[key] = Secret(frame["values"][key])
        frame["values"].clear()
        del frame
        kwargs.update(secrets)
    status, outputs = 0, []
    invocation_started = False
    failure = None
    try:
        prepared = {}
        if task.get("prepared_archive") is not None:
            require(sdk is not None)
            from flow_sdk._prepared import install

            prepared = resources.enter_context(
                install(
                    task["source_utf8"],
                    record["record_id"],
                    task.get("prepared_archive"),
                )
            )
        _load_captured_task_module(tree, record["record_id"])
        module, function = _resolve_task_callable(
            task["callable"]["module"],
            name,
            decorated,
            sdk,
            record["record_id"],
            prepared,
        )
        callable_code = function.__code__
        invocation_started = True
        if decorated:
            outputs = sdk._invoke(
                module,
                name,
                kwargs,
                binding,
                context["configuration"],
                task.get("file_outputs"),
                task.get("file_inputs"),
                runtime,
                secrets,
                result_reporting,
            )
        else:
            require(function(context, **kwargs) is None)
    except BaseException as error:
        if invocation_started:
            failure = _failure_metadata(
                error,
                callable_code,
                record["record_id"],
                bool(task.get("secret_bindings")),
            )
        print("TASK_FAILED", file=sys.stderr)
        status, outputs = 1, []
    finally:
        for secret in secrets.values():
            secret.close()
        secrets.clear()
    entries = {
        "outcome": text("SUCCEEDED" if status == 0 else "FAILED"),
        "output_slots": {"tag": "list", "items": outputs},
        "effect_intent_ids": {"tag": "list", "items": []},
        "diagnostic_id": {"tag": "null"},
    }
    if failure is not None:
        entries["failure"] = failure
    channel.send(
        dict(
            binding,
            major=1,
            minor=0,
            type="COMPLETION_PROPOSED",
            sequence="1",
            message_id=message_id(binding["channel_id"], "WORKER_TO_PARENT", 1),
            payload={
                "tag": "map",
                "entries": entries,
            },
        )
    )
    channel.socket.close()
    return status
