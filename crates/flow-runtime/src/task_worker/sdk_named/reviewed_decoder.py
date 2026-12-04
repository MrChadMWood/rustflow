# Sealed executor suffix, appended only by the nondefault Rust fixture.
# The captured functions are construction witnesses that intentionally raise.
# The exact, immutable fixture below supplies the bodies instead; the stock
# named adapter still resolves the captured decorated selectors and validates
# their declaration/signatures before invoking these bodies.
_named_adapter = _resolve_native_producer
_sdk_decode = decode
_sdk_encode = encode
_resolve_captured = _resolve_task_callable
_LEFT = {"id": "json", "version": 1, "max_bytes": 8}
_RIGHT = {"id": "pickle", "version": 1, "max_bytes": 32}
_RESULT = {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}


def _fixture_producer():
    return {"left": False, "right": (20,)}


def _fixture_consumer(payload):
    # Private scratch sentinel, not a completion or authority.
    with open("reviewed-consumer-entered", "x"):
        pass
    require(type(payload) is tuple and payload == (20,))
    return payload[0] + 22


def _resolve_native_producer(channel, binding, task, permission):
    import time
    from types import FunctionType

    _, origin = permission["origin_pin"]
    require(origin["definition_id"] == _REVIEWED["definition"])
    require(origin["loader"]["source_digest"] == _REVIEWED["source"])
    require(origin["loader"]["environment_id"] == _REVIEWED["environment"])
    require(origin["producer"]["slots"] == {"left": _LEFT, "right": _RIGHT})
    require(origin["consumer"]["codec"] == _RESULT)
    require(origin["edge"] == {
        "producer": "producer", "consumer": "consumer", "slot": "right", "parameter": "payload",
    })
    consuming = "native_input" in task
    role = "consumer" if consuming else "producer"
    require(task["callable"] == {"module": "rustflow_captured", "qualname": role + ".__wrapped__"})
    require("native_outputs" in task)
    lease = permission["lease_until_ms"]

    def live():
        require(type(lease) is int and time.time_ns() // 1_000_000 < lease)

    live()
    if consuming:
        argument = task["native_input"]
        fields = {"parameter", "slot", "sha256", "handle", "commit", "outcome"}
        exact(argument, fields | {"receipt", "approval", "identity"})
        require(argument == permission["input"])
        approved = argument["approval"]
        exact(approved, {"fence", "receipt", "codec", "decoder", "environment", "expires_at_ms"})
        require(approved["fence"] == permission["fence"] and approved["receipt"] == argument["receipt"])
        producer = argument["receipt"]["completion"]
        fence = permission["fence"]
        require(
            producer["commit"] == argument["commit"]
            and producer["outcome"] == argument["outcome"]
            and producer["status"] == "Succeeded"
            and producer["fence"]["deployment"] == fence["deployment"]
            and producer["fence"]["epoch"] == 1
            and producer["fence"]["invocation"] == dict(fence["invocation"], task="producer")
        )
        require(
            argument["parameter"] == "payload" and argument["slot"] == "right"
            and argument["sha256"] == _REVIEWED["right"]
            and argument["handle"] == {"slot": 0, "codec": _RIGHT, "size": 16}
            and approved["codec"] == _RIGHT
            and approved["decoder"] == _REVIEWED["decoder"]
            and approved["environment"] == _REVIEWED["environment"]
            and type(approved["expires_at_ms"]) is int and lease <= approved["expires_at_ms"]
        )
        info = os.fstat(task["input_fd"])
        require(argument["identity"] == [str(info.st_dev), str(info.st_ino)])
        # Pass only the original adapter fields onward. Its handle and digest
        # checks still run on the same sealed FD, before the guarded decode.
        argument = {key: argument[key] for key in fields}
        task = dict(task, native_input=argument)
        permission = dict(permission, input=argument)

    def decode_fixed(stage, file):
        live()
        require(consuming and stage == {"slot": 0, "codec": _RIGHT, "size": 16})
        return _sdk_decode(stage, file)

    def encode_fixed(stage, file, value):
        if consuming:
            require(stage == {"slot": 0, "codec": _RESULT} and type(value) is int and value == 42)
            return _sdk_encode(stage, file, value)
        # The regular adapter checks writer identity, access, seals, and
        # position before body entry. Check the resulting prefix in-place
        # without moving the offset used by the native installer.
        right = stage == {"slot": 1, "codec": _RIGHT}
        require((right and type(value) is tuple and value == (20,))
                or (stage == {"slot": 0, "codec": _LEFT} and value is False))
        with os.fdopen(os.dup(file.fileno()), "rb", buffering=0) as check:
            count = _sdk_encode(stage, file, value)
            require(type(count) is int and count == (16 if right else 5))
            prefix = os.pread(check.fileno(), count, 0)
            require(("sha256:" + hashlib.sha256(prefix).hexdigest() == _REVIEWED["right"])
                    if right else prefix == b"false")
        return count

    def fixture_body(*args):
        module, _ = _resolve_captured(*args)
        require(args[1] == role)
        return module, _fixture_consumer if consuming else _fixture_producer

    # Reuse the stock adapter in a private scope: no stock worker, SDK
    # module, or shared globals are modified. In particular, its origin/fence,
    # loader/SDK, interpreter, source, slot and body-lease checks still apply.
    run = FunctionType(
        _named_adapter.__code__,
        dict(globals(), decode=decode_fixed, encode=encode_fixed, _resolve_task_callable=fixture_body),
    )
    run(channel, binding, task, permission)
