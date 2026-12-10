"""Authored checkpoint phases on the bounded local worker exchange."""

import json

from ._local_worker import _HEX_DIGITS, _execute, main
from .local import _Defer, _decode, _plan, _scalar, _task_entries, _version_one


CHECKPOINT_LIMIT = 2048  # Hex and the envelope fit the worker reply limit.


def _declarations(source):
    code, tasks = _plan(source, allow_assets=False, allow_deferral=True)
    if not any("deferral" in options for options in tasks.values()):
        raise ValueError("deferral plan needs an explicit checkpoint_v1 opt-in")
    return code, tasks


def _decode_deferral(raw):
    message = _decode(raw)
    if not _version_one(message):
        raise ValueError("invalid checkpoint frame")
    code, tasks = _declarations(message["source"])
    phase = message.get("phase")
    if phase == "validate":
        if message.keys() != {"version", "phase", "source", "tasks"}:
            raise ValueError("invalid declaration frame")
        # Match value and type while ignoring member order. Python equality
        # alone conflates bool and int.
        def canonical(value):
            return json.dumps(value, sort_keys=True, allow_nan=False)

        expected = sorted(_task_entries(tasks), key=lambda entry: entry["name"])
        if canonical(message["tasks"]) != canonical(expected):
            raise ValueError("checkpoint plan does not match authored declarations")
        return lambda: {"version": 1, "status": "validated"}

    keys = {"version", "phase", "source", "task", "inputs"}
    if message.keys() != (keys | {"checkpoint_hex"} if phase == "continuation" else keys):
        raise ValueError("invalid checkpoint attempt frame")
    name = message["task"]
    options = tasks[name]
    inputs = message["inputs"]
    if type(inputs) is not dict or inputs.keys() != options["inputs"].keys() or not all(
        map(_scalar, inputs.values())
    ):
        raise ValueError("invalid checkpoint task inputs")
    if "deferral" in options:
        if phase == "continuation":
            text = message["checkpoint_hex"]
            if (
                type(text) is not str
                or not 2 <= len(text) <= 2 * CHECKPOINT_LIMIT
                or any(char not in _HEX_DIGITS for char in text)
            ):
                raise ValueError("invalid continuation checkpoint")
            inputs["checkpoint"] = bytes.fromhex(text)
        elif phase in ("first", "classified_retry"):
            inputs["checkpoint"] = None
        else:
            raise ValueError("opted-in task is missing its phase")
    elif phase != "ordinary":
        raise ValueError("phase requires authored deferral")

    def cooperative_return(value):
        if type(value) is not _Defer:
            return None
        if (
            phase != "first"
            or type(value.delay_ms) is not int
            or not 1 <= value.delay_ms <= 60_000
            or type(value.checkpoint) is not bytes
            or not 1 <= len(value.checkpoint) <= CHECKPOINT_LIMIT
        ):
            # Invalid cooperative ends are not known failures or retries.
            raise SystemExit(2)
        return {
            "version": 1, "status": "deferred", "delay_ms": value.delay_ms,
            "checkpoint_hex": value.checkpoint.hex(),
        }

    return lambda: _execute(
        code, name, inputs, "retry" in options, False, cooperative_return=cooperative_return,
    )


if __name__ == "__main__":
    main(private_decoder=_decode_deferral)
