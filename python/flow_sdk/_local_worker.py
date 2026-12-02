"""Private one-request subprocess for the Linux local preview."""

import os
import sys

from . import _local_object
from .local import (
    COMPLETED_EMPTY,
    RetryTask,
    _ARTIFACT_LIMIT,
    _MATERIALIZATION_ASSET_LIMIT,
    _WIRE_LIMIT,
    _completed_empty_producer,
    _decode,
    _encode,
    _has_objects,
    _identifier,
    _materialization_graph,
    _mixed_producer,
    _plan,
    _reject_all_done,
    _reject_deadlines,
    _reject_extended_retry,
    _reject_objects,
    _reject_subsettable,
    _scalar,
    _subset_pair_producer,
    _subset_producer,
    _task_entries,
    _version_one,
)

# The coordinator owns artifact storage. Object bytes stay off the protocol pipe.
_HEX_DIGITS = frozenset("0123456789abcdef")
_NO_OBJECT_IO = object()


def _input_value(value, artifacts):
    if _scalar(value):
        return value
    if artifacts and type(value) is dict and value.keys() == {"bytes_hex"}:
        text = value["bytes_hex"]
        if (
            type(text) is str
            and len(text) <= 2 * _ARTIFACT_LIMIT
            and len(text) % 2 == 0
            and all(digit in _HEX_DIGITS for digit in text)
        ):
            return bytes.fromhex(text)
    raise ValueError("invalid worker input value")


def _object_staging(message, inputs, name, tasks):
    options = tasks.get(name)
    if options is None:
        raise ValueError("worker task does not match local plan")
    expected_inputs = {
        parameter: tasks[producer]["output_codec"]
        for parameter, producer in options["inputs"].items()
        if "output_codec" in tasks[producer]
    }
    expected_output = options.get("output_codec")
    fields = {"inputs", "output"} if expected_output is not None else {"inputs"}
    if type(message) is not dict or message.keys() != fields:
        raise ValueError("invalid object worker request")
    handles = message["inputs"]
    if (
        type(handles) is not dict or handles.keys() != expected_inputs.keys()
        or inputs.keys() & handles.keys()
        or (inputs.keys() | handles.keys()) != options["inputs"].keys()
    ):
        raise ValueError("object inputs do not match local plan")
    for parameter, expected in expected_inputs.items():
        _local_object.handle(handles[parameter], expected)
    if expected_output is not None:
        _local_object.handle(message["output"], expected_output)
    return message


def _request(raw):
    message = _decode(raw)
    if not _version_one(message):
        raise ValueError("invalid worker request")
    if "empty_asset" in message:
        if (
            message.keys() != {
                "version", "source", "task", "inputs", "artifacts",
                "materialization_assets", "empty_asset",
            }
            or message["artifacts"] is not True
            or type(message["inputs"]) is not dict
            or message["inputs"]
        ):
            raise ValueError("invalid mixed worker request")
        code, tasks = _plan(message["source"])
        _reject_objects(tasks.values())
        _reject_deadlines(tasks.values())
        empty_asset = message["empty_asset"]
        producer = _mixed_producer(_task_entries(tasks), empty_asset)
        if (
            message["task"] != producer["name"]
            or message["materialization_assets"] != producer["assets"]
        ):
            raise ValueError("mixed worker request does not match local plan")
        return (
            code, producer["name"], {}, False, True, producer["assets"], None, False, empty_asset
        )
    if "completed_empty" in message:
        if (
            message.keys() != {"version", "source", "task", "inputs", "completed_empty"}
            or message["completed_empty"] is not True
            or type(message["inputs"]) is not dict
            or message["inputs"]
        ):
            raise ValueError("invalid completed-empty worker request")
        code, tasks = _plan(message["source"])
        _reject_objects(tasks.values())
        _reject_deadlines(tasks.values())
        producer = _completed_empty_producer(_task_entries(tasks))
        if message["task"] != producer["name"]:
            raise ValueError("completed-empty worker request does not match local plan")
        return code, producer["name"], {}, False, False, None, None, True
    artifacts = message.pop("artifacts", False)
    object_io = message.pop("object_io", _NO_OBJECT_IO)
    singular = "requested_asset" in message
    pair = "requested_assets" in message
    if singular and pair:
        raise ValueError("invalid selected worker request")
    requested_asset = message.pop("requested_asset", None)
    requested_assets = message.pop("requested_assets", None)
    materialization_assets = None
    if "materialization_assets" in message:
        materialization_assets = message.pop("materialization_assets")
        if (
            singular
            or pair
            or artifacts is not True
            or type(materialization_assets) is not list
            or not 2 <= len(materialization_assets) <= _MATERIALIZATION_ASSET_LIMIT
        ):
            raise ValueError("invalid worker materialization request")
    if type(artifacts) is not bool or message.keys() != {
        "version",
        "source",
        "task",
        "inputs",
    }:
        raise ValueError("invalid worker request")
    name = message["task"]
    inputs = message["inputs"]
    if not _identifier(name) or type(inputs) is not dict:
        raise ValueError("invalid worker task or inputs")
    if materialization_assets is not None and (
        len(inputs) > 2 or (len(inputs) == 2 and not all(map(_scalar, inputs.values())))
    ):
        raise ValueError("invalid worker materialization request")
    # Inline input bytes have their own limit, independent of the output batch.
    inputs = {key: _input_value(value, artifacts) for key, value in inputs.items()}
    parameter = "requested_assets" if pair else "requested_asset" if singular else None
    code, tasks = _plan(message["source"], subset_parameter=parameter)
    if _has_objects(tasks.values()):
        if artifacts or parameter is not None or materialization_assets is not None:
            raise ValueError("invalid route for object worker request")
        staging = _object_staging(object_io, inputs, name, tasks)
        return code, name, inputs, False, False, None, None, False, None, staging
    if object_io is not _NO_OBJECT_IO:
        raise ValueError("object worker request needs an object plan")
    if artifacts:
        _reject_deadlines(tasks.values())
        _reject_all_done(tasks.values())
        _reject_extended_retry(tasks.values())
    if parameter is not None:
        entries = _task_entries(tasks)
        producer = (
            _subset_pair_producer(entries, requested_assets)
            if pair
            else _subset_producer(entries, requested_asset)
        )
        if not artifacts or inputs or name != producer["name"]:
            raise ValueError("invalid selected worker request")
        if pair:
            # Keep the original selected keys for batch validation even if the
            # producer mutates the list it receives.
            inputs = {"requested_assets": requested_assets.copy()}
            return code, name, inputs, False, artifacts, requested_assets
        return code, name, inputs, False, artifacts, None, requested_asset
    _reject_subsettable(tasks.values())
    options = tasks.get(name)
    # Control edges are validated in the plan, not passed as function arguments.
    if options is None or inputs.keys() != options["inputs"].keys():
        raise ValueError("worker request does not match local plan")
    # The plan's declared keys are already validated, unique and sorted.
    if (
        materialization_assets is not None
        and (
            materialization_assets != options.get("assets")
            or "retry" in options
            or (inputs and options.get("after"))
        )
    ):
        raise ValueError("worker materialization request does not match local plan")
    if materialization_assets is not None and len(inputs) == 2:
        # A two-input batch requires the exact static materialization graph.
        # A scalar-compatible frame alone does not prove distinct ordinary roots.
        _materialization_graph(_task_entries(tasks))
    return code, name, inputs, "retry" in options, artifacts, materialization_assets


def _execute(
    code,
    name,
    inputs,
    retry_enabled,
    artifacts,
    materialization_assets=None,
    requested_asset=None,
    completed_empty=False,
    empty_asset=None,
    object_io=None,
):
    if object_io is not None:
        try:
            decoded = {
                parameter: _local_object.decode(staged)
                for parameter, staged in object_io["inputs"].items()
            }
        except _local_object.InputReadError:
            return {"version": 1, "status": "object_failed", "stage": "input_read"}
        except Exception:
            return {"version": 1, "status": "object_failed", "stage": "decode"}
        inputs = inputs | decoded
    namespace = {"__name__": "_flow_local_source"}
    # Module initialization and import errors are not task classifications.
    exec(code, namespace)
    function = namespace[name]
    if requested_asset is not None:
        value = function(requested_asset=requested_asset)
        if type(value) is bytes and len(value) <= _ARTIFACT_LIMIT:
            return {
                "version": 1,
                "status": "succeeded",
                "value": {"bytes_hex": value.hex()},
            }
        return {"version": 1, "status": "failed"}
    try:
        value = function(**inputs)
    except RetryTask as exc:
        if materialization_assets is None and retry_enabled and type(exc) is RetryTask:
            return {"version": 1, "status": "retryable"}
        raise
    if object_io is not None and "output" in object_io:
        failure = _local_object.encode(object_io["output"], value)
        if failure is not None:
            return {"version": 1, "status": "object_failed", "stage": failure}
        return {"version": 1, "status": "object"}
    if completed_empty:
        status = "completed_empty" if value is COMPLETED_EMPTY else "failed"
        return {"version": 1, "status": status}
    if empty_asset is not None:
        if type(value) is not dict or len(value) != 2:
            return {"version": 1, "status": "failed"}
        # Validate and serialize the same entries even if task code retains the dict.
        value = value.copy()
        if (
            len(value) != 2
            or any(type(key) is not str for key in value)
            or value.keys() != set(materialization_assets)
            or value[empty_asset] is not COMPLETED_EMPTY
        ):
            return {"version": 1, "status": "failed"}
        byte_key = next(key for key in materialization_assets if key != empty_asset)
        data = value[byte_key]
        if type(data) is not bytes or len(data) > _ARTIFACT_LIMIT:
            return {"version": 1, "status": "failed"}
        return {
            "version": 1,
            "status": "mixed",
            "asset": byte_key,
            "empty_asset": empty_asset,
            "value": {"bytes_hex": data.hex()},
        }
    if materialization_assets is not None:
        if type(value) is not dict or len(value) != len(materialization_assets):
            return {"version": 1, "status": "failed"}
        # Validate and serialize the same entries even if task code retains the dict.
        value = value.copy()
        if (
            any(type(key) is not str or type(data) is not bytes for key, data in value.items())
            or value.keys() != set(materialization_assets)
            or sum(map(len, value.values())) > _ARTIFACT_LIMIT
        ):
            return {"version": 1, "status": "failed"}
        return {
            "version": 1,
            "status": "succeeded",
            "outputs": {
                key: {"bytes_hex": value[key].hex()} for key in materialization_assets
            },
        }
    if _scalar(value):
        return {"version": 1, "status": "succeeded", "value": value}
    if artifacts and type(value) is bytes and len(value) <= _ARTIFACT_LIMIT:
        return {"version": 1, "status": "succeeded", "value": {"bytes_hex": value.hex()}}
    return {"version": 1, "status": "failed"}


def main():
    try:
        # os.dup is close-on-exec; application output and its subprocesses see
        # /dev/null as stdout and stderr, not the protocol pipe.
        reply_fd = os.dup(1)
        os.register_at_fork(after_in_child=lambda: os.close(reply_fd))
        owner = os.getpid()
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), 1)
            os.dup2(sink.fileno(), 2)
        request = _request(sys.stdin.buffer.read(_WIRE_LIMIT + 1))
    except BaseException:
        # No user code ran. An invalid/missing protocol response is not a task
        # outcome; the native side decides how to record an ambiguous attempt.
        os._exit(2)

    try:
        response = _execute(*request)
    except Exception:
        response = {"version": 1, "status": "failed"}
    except BaseException:
        # Process cancellation/system exit is not an ordinary task exception.
        os._exit(2)
    try:
        if os.getpid() != owner:
            os._exit(2)
        data = _encode(response)
        if os.write(reply_fd, data) != len(data):
            os._exit(2)
    except BaseException:
        os._exit(2)
    # The reply is the only output. Do not run process or task atexit hooks.
    os._exit(0)


if __name__ == "__main__":
    main()
