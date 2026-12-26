"""Fixed one-shot consumer for the private typed-config authoring probe."""

import os
import re

from ._local_config import _lower
from ._local_worker import _execute, main
from .local import _decode, _version_one


def _values(references):
    # Only called after the worker independently matched the bounded source
    # declaration. No fallbacks, interpolation or reads of names from the frame.
    batch = os.environb.get(references["batch_size"]["env"].encode("ascii"), b"")
    token = os.environb.get(references["token"]["env"].encode("ascii"), b"")
    if (
        not 0 < len(batch) <= 20 or not re.fullmatch(rb"(?:0|-?[1-9][0-9]*)", batch)
        or not 0 < len(token) <= 4096
    ):
        return None
    count = int(batch)
    if not -(2**63) <= count < 2**63:
        return None
    try:
        secret = token.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return {"batch_size": count, "token": secret}


def _decode_candidate(raw):
    request = _decode(raw)
    if not _version_one(request) or request.keys() != {"version", "source", "task", "config"}:
        raise ValueError("invalid typed config request")
    code, task, references = _lower(request["source"])
    if request["task"] != task or request["config"] != references:
        raise ValueError("typed config request does not match source")

    values = _values(references)
    if values is None:
        # Valid request, known setup failure. Neither module nor task ran.
        # Do not expose which worker-provisioned variable failed validation.
        return lambda: {"version": 1, "status": "failed"}
    return lambda: _execute(code, task, values, False, False)


if __name__ == "__main__":
    main(private_decoder=_decode_candidate)
