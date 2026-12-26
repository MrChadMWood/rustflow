"""Broker for the private backfill test at the ordinary worker executor seam.

Only the checked-in test's trusted source is run. No production bootstrap
transport, sealed SDK loader, task authority, or output acceptance lives here.
"""

import ast
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path
import sys
import sysconfig
import time


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


class ProposalSink:
    def __init__(self):
        self.proposal = None
        self.socket = self

    def send(self, proposal):
        assert self.proposal is None
        self.proposal = proposal

    def close(self):
        pass


def main():
    assert sys.implementation.name == "cpython" and sys.version_info >= (3, 11)
    assert sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode
    mode, checkout = sys.argv[1:]
    checkout = Path(checkout).resolve(strict=True)
    sdk = checkout / "rflow"
    worker = sdk / "_worker"
    framing = (worker / "framing.py").read_bytes()
    bootstrap = (worker / "bootstrap.py").read_bytes()
    values = (worker / "values.py").read_bytes()
    executor = values + b"\n" + (worker / "task.py").read_bytes()
    # Bind this trusted checkout inventory independently of import resolution.
    # This digest is not a shipped SDK bundle or sealed-handle proof.
    inventory = []
    for module in sorted(p for p in sdk.rglob("*.py") if p.parent != worker):
        raw = module.read_bytes()
        inventory.append([module.relative_to(sdk).as_posix(), len(raw), digest(raw)])
    sdk_bytes = json.dumps(inventory, separators=(",", ":"), ensure_ascii=True).encode()
    with open("/proc/self/exe", "rb") as image:
        observed = {
            "image": "sha256:" + hashlib.file_digest(image, "sha256").hexdigest(),
            "abi": sysconfig.get_config_var("SOABI"),
            "sdk": digest(sdk_bytes),
            "sdk_bytes": str(len(sdk_bytes)),
            "framing": digest(framing),
            "framing_bytes": str(len(framing)),
        }
    raw = sys.stdin.buffer.read(16385)
    assert 0 < len(raw) <= 16384
    scope = {"__name__": "backfill_executor_fixture"}
    exec(compile(values, "builtin:rflow/_worker/values.py", "exec"), scope)
    if mode == "observe":
        source = raw.decode()
        _, observed["ast"] = scope["code_digest"](ast.parse(source), source)
        print(json.dumps(observed))
        return

    assert mode == "execute"
    request = json.loads(raw)
    admission, binding, task = (request[key] for key in ("native", "binding", "task"))
    fence = admission["fence"]
    environment = request["environment"]["payload"]
    assert binding["run_id"] == fence["invocation"]["run"] == admission["invocation"]["id"]["run"]
    assert binding["attempt_id"] == "attempt:r128:" + fence["attempt"]
    assert binding["incarnation"] == "incarnation:r128:" + fence["deployment"]["incarnation"]
    assert fence["invocation"] == admission["invocation"]["id"]
    assert fence["epoch"] == 1 and fence["invocation"]["task"].startswith("up:sha256:")
    assert task["callable"] == {"module": "rustflow_captured", "qualname": "up.__wrapped__"}
    assert environment["interpreter_digest"] == observed["image"]
    assert environment["abi"] == observed["abi"]
    assert task["implementation_descriptor"]["interpreter_identity"] == environment[
        "interpreter_identity"
    ]
    files = {entry["path"]: entry for entry in environment["dependency_files"]}
    for path, data in [
        ("private-backfill/checkout-sdk", sdk_bytes),
        ("rflow/_worker/framing.py", framing),
        ("rflow/_worker/bootstrap.py", bootstrap),
        ("rflow/_worker/task.py", executor),
    ]:
        entry = files["builtin:" + path]
        assert entry["size_bytes"] == str(len(data)) and entry["digest"] == digest(data)

    for name, code in [
        ("framing.py", framing), ("bootstrap.py", bootstrap), ("task.py", executor)
    ]:
        exec(compile(code, "builtin:rflow/_worker/" + name, "exec"), scope)

    class CheckoutSdk:
        def __init__(self, pinned):
            assert pinned == observed["sdk"]

        def install(self, role):
            assert role == "worker"
            sys.path.insert(0, str(checkout))
            from rflow import authoring

            assert Path(authoring.__file__).resolve() == sdk / "authoring.py"
            return nullcontext(authoring)

    # Same source verifier, decorated-callable resolution, task body and
    # output serialization as the ordinary executor. The broker supplies
    # exact runtime inputs without representing them as a workspace permit.
    scope["load_sdk_handle"] = CheckoutSdk
    task["authoring"] = observed["sdk"]
    partition = task["runtime_context"]["partition_key"]["value"]
    runtime_inputs = {"input_bindings": task["input_bindings"], "partition_key": partition}
    task["permission"] = {"tag": "map", "entries": runtime_inputs}
    assert scope["decode_value"](partition)["values"] == {"day": int(request["utc_start"])}
    assert time.time_ns() // 1_000_000 < admission["lease_until_ms"]
    sink = ProposalSink()
    assert scope["execute_task"](sink, binding, task, runtime_inputs) == 0
    assert sink.proposal is not None
    print(json.dumps(sink.proposal))


if __name__ == "__main__":
    main()
