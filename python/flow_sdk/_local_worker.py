"""Private one-request subprocess for the Linux local preview."""

import os
import sys

from .local import (
    _WIRE_LIMIT,
    _decode,
    _encode,
    _identifier,
    _plan,
    _scalar,
    _version_one,
)


def _request(raw):
    message = _decode(raw)
    if not _version_one(message) or message.keys() != {
        "version",
        "source",
        "task",
        "inputs",
    }:
        raise ValueError("invalid worker request")
    name = message["task"]
    inputs = message["inputs"]
    if (
        not _identifier(name)
        or type(inputs) is not dict
        or not all(map(_scalar, inputs.values()))
    ):
        raise ValueError("invalid worker task or inputs")
    code, tasks = _plan(message["source"])
    if name not in tasks or inputs.keys() != tasks[name].keys():
        raise ValueError("worker request does not match local plan")
    return code, name, inputs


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
        code, name, inputs = _request(sys.stdin.buffer.read(_WIRE_LIMIT + 1))
    except BaseException:
        # No user code ran. An invalid/missing protocol response is not a task
        # outcome; the native side decides how to record an ambiguous attempt.
        os._exit(2)

    try:
        namespace = {"__name__": "_flow_local_source"}
        exec(code, namespace)
        value = namespace[name](**inputs)
    except Exception:
        response = {"version": 1, "status": "failed"}
    except BaseException:
        # Process cancellation/system exit is not an ordinary task exception.
        os._exit(2)
    else:
        if _scalar(value):
            response = {"version": 1, "status": "succeeded", "value": value}
        else:
            response = {"version": 1, "status": "failed"}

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
