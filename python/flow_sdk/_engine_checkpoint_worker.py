"""Checkpoint task bodies for the engine worker (one request, one reply).

The request is the engine worker's version 1 scalar request for a plan that
declares ``deferral="checkpoint_v1"``. A task with that declaration receives
the keyword ``checkpoint``: ``None`` on a dispatch that no deferral preceded,
and otherwise the exact bytes of the latest committed checkpoint. It may
return ``defer(delay_ms=, checkpoint=)`` from any dispatch; the engine
decides whether the deferral is accepted.
"""

from ._local_worker import _HEX_DIGITS, _execute, bound_views, main
from .local import _Defer, _decode, _plan, _scalar, _version_one

# Hex in both directions stays far inside the 64 MiB frame. The engine
# stores a small checkpoint inline and a larger one in the artifact store.
CHECKPOINT_BYTES = 1 << 20
# The engine's own default bound; a deployment may refuse less.
MAX_DELAY_MS = 30 * 24 * 60 * 60 * 1000


def _checkpoint(text):
    if (
        type(text) is not str
        or len(text) % 2
        or len(text) > 2 * CHECKPOINT_BYTES
        or any(char not in _HEX_DIGITS for char in text)
    ):
        raise ValueError("invalid checkpoint")
    return bytes.fromhex(text)


def _decode_request(raw):
    message = _decode(raw)
    keys = {"version", "source", "task", "inputs"}
    if not _version_one(message) or message.keys() - {"checkpoint_hex", "bound"} != keys:
        raise ValueError("invalid checkpoint request")
    code, tasks = _plan(message["source"], allow_assets=False, allow_deferral=True)
    name = message["task"]
    if type(name) is not str or name not in tasks:
        raise ValueError("unknown task")
    options = tasks[name]
    inputs = message["inputs"]
    if type(inputs) is not dict or inputs.keys() != options["inputs"].keys() or not all(
        map(_scalar, inputs.values())
    ):
        raise ValueError("invalid checkpoint task inputs")
    inputs = inputs | bound_views(message.get("bound"), options)
    resumable = "deferral" in options
    if resumable:
        inputs["checkpoint"] = (
            _checkpoint(message["checkpoint_hex"]) if "checkpoint_hex" in message else None
        )
    elif "checkpoint_hex" in message:
        raise ValueError("a checkpoint requires a declared deferral")

    def cooperative_return(value):
        if type(value) is not _Defer:
            return None
        if (
            not resumable
            or type(value.delay_ms) is not int
            or not 1 <= value.delay_ms <= MAX_DELAY_MS
            or type(value.checkpoint) is not bytes
            or len(value.checkpoint) > CHECKPOINT_BYTES
        ):
            # An invalid cooperative end is not a known failure or a retry.
            raise SystemExit(2)
        return {
            "version": 1, "status": "deferred", "delay_ms": value.delay_ms,
            "checkpoint_hex": value.checkpoint.hex(),
        }

    return lambda: _execute(
        code, name, inputs, "retry" in options, False, cooperative_return=cooperative_return,
    )


if __name__ == "__main__":
    main(private_decoder=_decode_request)
