# Appended to the separately reviewed, exact installed _local_object source.
# Neither mode imports a project, and only the fixed producer creates payloads.
def _reviewed_fixture():
    import hashlib
    import sysconfig
    import time

    abi, mode = sys.argv[1:3]
    if sys.implementation.name != "cpython" or sysconfig.get_config_var("SOABI") != abi:
        raise SystemExit("fixture ABI mismatch")
    left = {"id": "json", "version": 1, "max_bytes": 8}
    right = {"id": "pickle", "version": 1, "max_bytes": 32}
    if mode == "produce":
        outputs = {}
        for index, (name, codec, value) in enumerate(
            [("left", left, False), ("right", right, (20,))]
        ):
            import fcntl

            fd = os.memfd_create("reviewed-output", os.MFD_ALLOW_SEALING | os.MFD_CLOEXEC)
            with os.fdopen(fd, "r+b", buffering=0) as extent:
                os.ftruncate(fd, codec["max_bytes"])
                # Linux F_ADD_SEALS; this reviewed CPython omits the name.
                fcntl.fcntl(fd, 1033, _EXTENT_SEALS)
                stage = {"slot": index, "codec": codec}
                handle(stage, codec, index, fd, output=True)
                size = encode(stage, os.fdopen(os.dup(fd), "r+b", buffering=0), value)
                if type(size) is not int or size <= 0:
                    raise SystemExit("fixture encode refused")
                outputs[name] = list(os.pread(fd, size, 0))
        return outputs
    if mode != "decode":
        raise SystemExit("fixture mode refused")
    expires, expected = sys.argv[3:]
    with open("/proc/self/fd/0", "rb", buffering=0) as data:
        stage = {"slot": 0, "codec": right, "size": 16}
        handle(stage, right, 0, data.fileno())
        if "sha256:" + hashlib.file_digest(data, "sha256").hexdigest() != expected:
            raise SystemExit("fixture bytes mismatch")
        data.seek(0)
        if time.time_ns() // 1_000_000 >= int(expires):
            raise SystemExit("fixture release expired")
        value = decode(stage, data)
    if type(value) is not tuple or value != (20,):
        raise SystemExit("fixture value mismatch")
    return value[0] + 22


print(json.dumps(_reviewed_fixture()))
