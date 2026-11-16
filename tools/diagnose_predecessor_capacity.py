"""Exploratory finite budget sweep; never selects or promotes a support profile."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools/tests"))
from test_environment_store import content_id
from test_predecessor_groups_execution import PredecessorGroupsExecution
from test_workflow_reuse import WorkflowReuse


# CPU usage excludes the observer. Peak RSS may include an inherited pre-exec
# launcher floor; it is neither native heap nor summed concurrent tree RSS.
OBSERVER = """import json
import os
import sys
import time
from pathlib import Path

started = time.perf_counter_ns()
try:
    observer_memory = {
        line.split(':', 1)[0]: int(line.split()[1])
        for line in Path('/proc/self/status').read_text().splitlines()
        if line.startswith(('VmRSS:', 'VmHWM:'))
    }
    observer_memory_error = (
        None if set(observer_memory) == {'VmRSS', 'VmHWM'} else 'MISSING_FIELDS'
    )
except (OSError, ValueError, IndexError) as error:
    observer_memory = None
    observer_memory_error = type(error).__name__
pid = os.fork()
if pid == 0:
    os.execv(sys.argv[2], sys.argv[2:])
os.waitid(os.P_PID, pid, os.WEXITED | os.WNOWAIT)
fields = Path(f'/proc/{pid}/stat').read_text().rsplit(') ', 1)[1].split()
ticks = os.sysconf('SC_CLK_TCK')
native_cpu = {
    name: int(fields[index]) / ticks
    for name, index in (
        ('native_user_s', 11), ('native_system_s', 12),
        ('waited_children_user_s', 13), ('waited_children_system_s', 14),
    )
}
try:
    reported_io = {
        key: int(value)
        for key, value in (
            line.split(':') for line in Path(f'/proc/{pid}/io').read_text().splitlines()
        )
    }
    io_error = None
except OSError as error:
    # Do not weaken native process privacy to obtain an optional OS counter.
    reported_io = None
    io_error = type(error).__name__
_, status, usage = os.wait4(pid, 0)
data = {
    name: getattr(usage, name)
    for name in ('ru_utime', 'ru_stime', 'ru_maxrss', 'ru_inblock', 'ru_oublock', 'ru_majflt', 'ru_minflt')
}
data.update(native_cpu)
data['pre_exec_observer_memory_kib'] = observer_memory
data['pre_exec_observer_memory_unavailable'] = observer_memory_error
data['ru_maxrss_interpretation'] = 'may include inherited pre-exec launcher floor; not native heap or concurrent process-tree RSS'
data['proc_io_reported'] = reported_io
data['proc_io_unavailable'] = io_error
data['wall_ns'] = time.perf_counter_ns() - started
data['native_exit_code'] = os.waitstatus_to_exitcode(status)
with open(sys.argv[1], 'x') as stream:
    json.dump(data, stream)
os._exit(os.waitstatus_to_exitcode(status))
"""


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def observed_call(case, *args, **kwargs):
    """Own the observer's process group, not just the observer PID."""
    argv = case.argv(*args, **kwargs)
    operation = args[0] if args else kwargs.get("operation", "run")
    environment = (
        {"PATH": "/nonexistent", "HOME": str(case.root)}
        if operation == "inspect" else getattr(case, "environment", None)
    )
    with subprocess.Popen(
        argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        env=environment, start_new_session=True,
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=20)
        except BaseException:
            # The native child inherits this group. Kill before inspecting or
            # copying its workspace, then observe termination of the observer.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            raise
    case.observations.append(dict(
        case=case.id(), argv=argv, exit_code=process.returncode,
        stdout=stdout, stderr=stderr,
    ))
    return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)


def retain_evidence(case, destination, data, setup_complete):
    """Evidence errors must not replace the workload result or skip cleanup."""
    errors = []
    try:
        if setup_complete:
            for name, action in (
                ("durable", lambda: durable_shape(case.workspace)),
                ("workspace_copy", lambda: shutil.copytree(
                    case.root, destination / "retained-workspace-and-inputs")),
            ):
                try:
                    value = action()
                    if name == "durable":
                        data[name] = value
                except Exception as error:
                    errors.append(f"{name}: {type(error).__name__}: {error}")
        data["evidence_errors"] = errors
        try:
            save(destination / "measurements.json", data)
        except Exception as error:
            errors.append(f"measurements_json: {type(error).__name__}: {error}")
            print(json.dumps(dict(
                result=data.get("result"), evidence_errors=errors,
                original_workspace=str(getattr(case, "root", "unknown")),
            )), file=sys.stderr, flush=True)
    finally:
        # If copying failed, retain the original rather than deleting the only
        # remaining failed workspace via TemporaryDirectory cleanup.
        if errors:
            root = getattr(case, "root", None)
            cleanups = []
            for cleanup in case._cleanups:
                callback = cleanup[0]
                owner = getattr(callback, "__self__", None)
                contains_source = False
                if isinstance(owner, tempfile.TemporaryDirectory) and root is not None:
                    try:
                        contains_source = Path(root).resolve().is_relative_to(Path(owner.name).resolve())
                    except (OSError, RuntimeError):
                        # A failed filesystem lookup must not skip process and
                        # unrelated-resource cleanup. Known fixture roots are
                        # absolute paths; component-wise lexical containment is
                        # the fallback, not a symlink-identity guarantee.
                        contains_source = Path(os.path.abspath(root)).is_relative_to(
                            Path(os.path.abspath(owner.name))
                        )
                if contains_source:
                    owner._finalizer.detach()
                    # Explicit TemporaryDirectory.cleanup still deletes an
                    # existing path after detachment. Suppress only callbacks
                    # owning this failed source; all other cleanup must run.
                    continue
                cleanups.append(cleanup)
            case._cleanups[:] = cleanups
        case.doCleanups()


def durable_shape(workspace):
    counts = {}
    largest = dict(values=0, values_and_keys=0, bytes=0)
    with sqlite3.connect(f"file:{workspace / 'metadata.sqlite'}?mode=ro", uri=True) as db:
        for table in ("facts", "records", "source_commands", "workflows", "task_completions"):
            counts[table] = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        counts["materializations"] = db.execute(
            "SELECT count(*) FROM records WHERE domain='materialization'"
        ).fetchone()[0]
        for (raw,) in db.execute(
            "SELECT canonical_body FROM facts UNION ALL SELECT canonical_body FROM records"
        ):
            value = json.loads(raw)
            stack = [value]
            values = keys = 0
            while stack:
                current = stack.pop()
                values += 1
                if isinstance(current, dict):
                    keys += len(current)
                    stack.extend(current.values())
                elif isinstance(current, list):
                    stack.extend(current)
            largest["values"] = max(largest["values"], values)
            largest["values_and_keys"] = max(largest["values_and_keys"], values + keys)
            largest["bytes"] = max(largest["bytes"], len(raw))
    return dict(counts=counts, largest_fact_or_record=largest)


def run_case(out, name, case_type, method, base_path, work):
    case = case_type(method)
    try:
        return run_case_inner(out, name, case, method, base_path, work)
    finally:
        # Also covers metadata/trace serialization failures before retention.
        case.doCleanups()


def run_case_inner(out, name, case, method, base_path, work):
    destination = out / f"{name}-{work}"
    destination.mkdir()
    baseline = json.loads(base_path.read_bytes())
    variant = copy.deepcopy(baseline)
    assert variant["status"] == "CANDIDATE_UNQUALIFIED"
    assert variant["approval_id"] is None
    del variant["profile_id"]
    variant["limits"]["parser_work"] = str(work)
    variant["profile_id"] = content_id("profile", variant)
    profile_path = (destination / "measurement-profile.json").resolve()
    save(profile_path, variant)
    case.profile = profile_path
    case.observations = []
    samples = []
    result = "INTERRUPTED"
    setup_complete = False
    archive = None
    try:
        case.setUp()
        setup_complete = True
        assert case.profile == profile_path
        native_hash = digest(case.flow)
        archive = out / f"native-{native_hash}"
        if not archive.exists():
            shutil.copy2(case.flow, archive)
        assert digest(archive) == native_hash
        case.flow = archive.resolve()

        def measured(*args, **kwargs):
            metrics = (destination / f"call-{len(samples)}.json").resolve()
            case.command_prefix = [sys.executable, "-I", "-S", "-c", OBSERVER, str(metrics)]
            started = time.perf_counter_ns()
            response = observed_call(case, *args, **kwargs)
            sample = json.loads(metrics.read_bytes())
            sample.update(
                enclosing_wall_ns=time.perf_counter_ns() - started,
                action=args[0] if args else kwargs.get("operation", "run"),
                intent=kwargs.get("intent"),
                returncode=response.returncode,
            )
            samples.append(sample)
            return response

        case.call = measured
        getattr(case, method)()
        result = "UNCHANGED_WORKLOAD_ASSERTIONS_PASS_NOT_QUALIFICATION"
    except Exception as error:
        result = f"{type(error).__name__}: {error}"
    finally:
        data = dict(
            scope="EXPLORATORY_BUDGET_SWEEP_NOT_QUALIFICATION",
            support_profile_selected=False,
            result=result,
            baseline_profile=str(base_path.relative_to(ROOT)),
            baseline_sha256=digest(base_path),
            work=work,
            profile_sha256=digest(profile_path),
            host=platform.platform(),
            tool_sha256=digest(Path(__file__)),
            measurements=samples,
            observations=case.observations,
            operation_traces=[
                dict(observation=index, data=json.loads(line.removeprefix("DX008_OPERATION ")))
                for index, observation in enumerate(case.observations)
                for line in observation.get("stderr", "").splitlines()
                if line.startswith("DX008_OPERATION ")
            ],
            limitations=[
                "one sample per workload/budget; not p95 or hard aggregate memory",
                "parser_work also determines the existing derived JSON node bound",
                "wait4 maxrss may include inherited pre-exec launcher floor; not native heap or concurrent process-tree RSS; do not subtract the observer value",
                "block counters are not physical I/O bytes",
                "proc I/O is OS accounting, not verified durable-media traffic",
                "native allocations and asset-command CPU are not measured",
                "these measurement profiles do not replace the preserved candidates",
            ],
        )
        if data["operation_traces"]:
            data["limitations"].append("instrumented operation traces: timing is not comparable to uninstrumented samples")
        if setup_complete:
            data.update(
                executed_binary=str(case.flow),
                executed_binary_sha256=digest(case.flow),
                retained_binary=str(archive) if archive else None,
            )
        retain_evidence(case, destination, data, setup_complete)
    print(json.dumps(dict(case=name, work=work, result=result), indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work", type=int, nargs="+", default=[75000, 100000, 150000, 200000])
    parser.add_argument("--journey", choices=["python", "yaml", "reuse"], nargs="+", default=["python", "yaml", "reuse"])
    args = parser.parse_args()
    if not 1 <= len(args.work) <= 8 or any(not 1 <= work <= 1000000 for work in args.work):
        parser.error("finite diagnostic sweep requires 1–8 budgets in 1..1000000")
    out = args.out.resolve()
    if not out.is_relative_to(ROOT / "target"):
        parser.error("diagnostic output must be under target/")
    out.mkdir(parents=True, exist_ok=False)
    bases = {
        "python": ROOT / "profiles/candidates/prepared-python-linux.json",
        "yaml": ROOT / "profiles/candidates/prepared-python-linux.json",
        "reuse": ROOT / "profiles/candidates/builder-linux.json",
    }
    before = {str(path): digest(path) for path in bases.values()}
    for name in args.journey:
        case_type = WorkflowReuse if name == "reuse" else PredecessorGroupsExecution
        method = (
            "test_combined_coordinate_selection_history_remains_usable" if name == "reuse"
            else f"test_{name}_groups_refuse_correct_restate_and_replay_source_free"
        )
        case_type.setUpClass()
        for work in args.work:
            run_case(out, name, case_type, method, bases[name], work)
    after = {str(path): digest(path) for path in bases.values()}
    assert before == after
    save(out / "preserved-profiles.json", dict(before=before, after=after))


if __name__ == "__main__":
    main()
