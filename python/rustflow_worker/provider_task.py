"""Shared verified-artifact worker; never imports captured author code."""

import hashlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .bootstrap import exact, message_id, require, text
    from .sdk_handle import load_sdk_handle
    from .values import decode_value


def execute_task(channel, binding, task, permission):
    from contextlib import ExitStack

    with ExitStack() as resources:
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
                "authoring",
                "declared_outputs",
                "runtime_context",
                "driver_authorization",
                "driver_artifact_digest",
            }
            | ({"secret_bindings"} if "secret_bindings" in task else set())
            | ({"result_reporting"} if "result_reporting" in task else set()),
        )
        # Invocation-level ordinary-Python trust does not widen provider reports.
        require(
            task.get("result_reporting", "RESTRICTIVE_V1")
            in ("RESTRICTIVE_V1", "TRUSTED_PYTHON_V1")
        )
        sdk = resources.enter_context(
            load_sdk_handle(task["authoring"]).install("worker")
        )
        require(task["input_bindings"] == permission["input_bindings"])
        authorization = task["driver_authorization"]["credential_use"]
        frame = channel.receive()
        exact(
            frame,
            {
                "kind",
                "binding",
                "permit_id",
                "driver_build_digest",
                "source_digest",
                "source_utf8",
            },
        )
        require(
            frame["kind"] == "DRIVER_CODE"
            and frame["binding"] == binding
            and frame["permit_id"] == permission["committed_permit_id"]
        )
        require(frame["driver_build_digest"] == authorization["driver_build_digest"])
        require(
            frame["source_digest"] == task["driver_artifact_digest"]
            and type(frame["source_utf8"]) is str
        )
        require(
            "sha256:" + hashlib.sha256(frame["source_utf8"].encode()).hexdigest()
            == task["driver_artifact_digest"]
        )
        code = compile(
            frame["source_utf8"],
            "provider-artifact:" + task["driver_artifact_digest"],
            "exec",
            dont_inherit=True,
        )
        values = {}
        if task.get("secret_bindings"):
            frame = channel.receive()
            exact(frame, {"kind", "binding", "permit_id", "references", "values"})
            require(
                frame["kind"] == "SECRET_INPUTS"
                and frame["binding"] == binding
                and frame["permit_id"] == permission["committed_permit_id"]
            )
            require(
                frame["references"] == task["secret_bindings"]
                and set(frame["values"]) == set(task["secret_bindings"])
            )
            for name, text_value in frame["values"].items():
                require(type(text_value) is str and bool(text_value))
                values[name] = bytearray(text_value.encode("utf-8"))
            frame["values"].clear()
            del frame
        status, outputs = 0, []
        try:
            namespace: dict[str, Any] = {"__name__": "rustflow_trusted_provider"}
            exec(code, namespace)
            operation = authorization["operation"]
            function = namespace.get(
                task["driver_authorization"]["descriptor"]["implementation"][
                    "entrypoint"
                ]
            )
            import types

            if not isinstance(function, types.FunctionType):
                raise ValueError("BOOTSTRAP_PROTOCOL_REJECTED")

            require(
                isinstance(function, types.FunctionType)
                and function.__module__ == namespace["__name__"]
            )
            request = dict(
                driver_id=authorization["driver_id"],
                operation=operation,
                **decode_value(task["input_bindings"]),
            )
            credential = values.get("credential")
            report = function(
                request, credential.decode("utf-8") if credential is not None else None
            )
            outputs = [
                {
                    "tag": "map",
                    "entries": dict(
                        sdk._output_metadata("json", port), value=sdk._value(value)
                    ),
                }
                for port, value in sorted(report.items())
            ]
        except BaseException:
            status, outputs = 1, []
        finally:
            for value in values.values():
                value[:] = b"\x00" * len(value)
                value.clear()
            values.clear()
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
                    "entries": {
                        "outcome": text("SUCCEEDED" if status == 0 else "FAILED"),
                        "output_slots": {"tag": "list", "items": outputs},
                        "effect_intent_ids": {"tag": "list", "items": []},
                        "diagnostic_id": {"tag": "null"},
                    },
                },
            )
        )
        channel.socket.close()
        return status
