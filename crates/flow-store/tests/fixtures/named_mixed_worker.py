"""Body/extent fixture run with the checked-in ordinary _local_object source.

Run only by the private native test parent. No production worker entry, wire,
or support for arbitrary pickle data. The fixed digest is a second constraint
on this reviewed fixture, not a rule for deciding whether other pickles are safe.
"""

import fcntl
import hashlib
import json
import os
import sys
import sysconfig
from types import ModuleType


_LEFT = {"id": "json", "version": 1, "max_bytes": 8}
_RIGHT = {"id": "pickle", "version": 1, "max_bytes": 32}
_RIGHT_DIGEST = "sha256:33c4d5a9db38595364c3ff7f9974f856218c0ed6a01dec9a61c32cf70fe40c82"
_codec = ModuleType("_local_object")


def _produce():
    return {"left": False, "right": (20,)}


def _consume(*, payload):
    assert type(payload) is tuple and payload == (20,)
    return payload[0] + 22


def _extent(name, mode):
    fd = os.memfd_create(name, os.MFD_ALLOW_SEALING | os.MFD_CLOEXEC)
    return os.fdopen(fd, mode, buffering=0)


def _encode_slot(index, codec, value):
    with _extent("named-output", "r+b") as extent:
        fd = extent.fileno()
        os.ftruncate(fd, codec["max_bytes"])
        fcntl.fcntl(fd, fcntl.F_ADD_SEALS, _codec._EXTENT_SEALS)
        stage = {"slot": index, "codec": codec}
        _codec.handle(stage, codec, index, fd, output=True)
        length = _codec.encode(stage, os.fdopen(os.dup(fd), "r+b", buffering=0), value)
        assert type(length) is int
        return list(os.pread(fd, length, 0))


def _selected_input(packet):
    if (packet["slot"], packet["parameter"]) != ("right", "payload"):
        raise SystemExit("selected named port mismatch")
    stage = packet["handle"]
    if _codec.descriptor(stage["codec"], normalized=True) != _RIGHT:
        raise SystemExit("selected codec mismatch")
    raw = bytes(packet["bytes"])
    if "sha256:" + hashlib.sha256(raw).hexdigest() != packet["digest"]:
        raise SystemExit("selected bytes mismatch")
    if packet["digest"] != _RIGHT_DIGEST:
        raise SystemExit("not the reviewed fixture representation")
    with _extent("named-input", "wb") as extent:
        fd = extent.fileno()
        extent.write(raw)
        fcntl.fcntl(fd, fcntl.F_ADD_SEALS, _codec._CONTENT_SEALS)
        with open(f"/proc/self/fd/{fd}", "rb", buffering=0) as reader:
            _codec.handle(stage, _RIGHT, 0, reader.fileno())
            return _codec.decode(stage, reader)


def _named_main():
    if sysconfig.get_config_var("SOABI") != "cpython-314-x86_64-linux-gnu":
        raise SystemExit("reviewed fixture environment unavailable")
    # These bytes are embedded in the Rust test, not taken from its packet.
    exec(compile(sys.argv[1], "_local_object.py", "exec"), _codec.__dict__)
    mode = sys.argv[2]
    if mode == "produce":
        values = _produce()
        return {
            name: _encode_slot(index, _codec.descriptor(codec, normalized=True), values[name])
            for index, (name, codec) in enumerate((("left", _LEFT), ("right", _RIGHT)))
        }
    assert mode == "consume"
    return _consume(payload=_selected_input(json.load(sys.stdin)))


print(json.dumps(_named_main()))
