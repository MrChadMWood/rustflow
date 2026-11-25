"""Real CPython third-party extension execution through the prepared native path."""

import hashlib
import json
import os
from pathlib import Path
import select
import shutil
import subprocess
import sys
import time
import unittest

import test_prepared_projects as prepared
import test_secret_worker as secrets
from tools.native_extension_fixture import load_native_fixture
from store_fixtures import database
from test_environment_store import content_id

ROOT = prepared.fixture.fixtures.ROOT


class PreparedNative(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        (wheel, _), cls.provenance = load_native_fixture(os.environ)
        cls.native_wheel = wheel.path
        prepared.PreparedProjects.setUpClass.__func__(cls)
        installer = Path(shutil.which("uv"))
        version = subprocess.run(
            [str(installer), "--version"], capture_output=True, text=True, check=True
        )
        cls.observations.append(
            dict(
                scope="EXPLICIT_PREPARATION_TOOL",
                path=str(installer.resolve()),
                sha256=hashlib.sha256(installer.read_bytes()).hexdigest(),
                version=version.stdout,
            )
        )

    call = prepared.PreparedProjects.call
    argv = prepared.PreparedProjects.argv
    prepare = prepared.PreparedProjects.prepare
    task_context = secrets.SecretWorker.task_context
    runtime_task_pause = secrets.SecretWorker.runtime_task_pause

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_PREPARED_NATIVE_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="PREPARED_LINUX_CPYTHON_NATIVE_EXTENSION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def setUp(self):
        prepared.PreparedProjects.setUp(self)
        self.grants = []
        self.wheel = self.native_wheel
        profile = json.loads(self.profile.read_bytes())
        profile.pop("profile_id")
        profile["limits"]["source_bytes"] = "524288"
        profile["profile_id"] = content_id("profile", profile)
        self.profile.write_text(json.dumps(profile))
        self.observations.append(
            dict(
                case=self.id(),
                scope="SELECTED_NATIVE_CANDIDATE_PROFILE",
                profile=profile,
                interpreter=sys.executable,
                interpreter_sha256=hashlib.sha256(
                    Path(sys.executable).read_bytes()
                ).hexdigest(),
                python_version=sys.version,
            )
        )
        self.workspace = self.root / "native-workspace"
        result = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.entry.write_text(
            "from flow_sdk import DAG\nfrom tasks import produce\nwith DAG('native') as workflow:\n    produce()\n"
        )
        self.tasks.write_text("""import types
from flow_sdk import task
from markupsafe import escape
from markupsafe import _speedups
assert type(_speedups._escape_inner) is types.BuiltinFunctionType
assert _speedups._escape_inner('<&') == '&lt;&amp;'
@task
def produce():
    import fcntl,os,importlib.machinery
    from markupsafe import _speedups as again
    assert again is _speedups
    assert isinstance(again.__loader__, importlib.machinery.ExtensionFileLoader)
    fd=int(again.__file__.rsplit('/',1)[-1])
    assert fcntl.fcntl(fd,1034)&15 == 15
    return {'escaped':str(escape('<&')), 'native':again._escape_inner('<&'),
            'module':again._escape_inner.__module__,'backing':again.__file__,
            'seals':fcntl.fcntl(fd,1034),'pid':os.getpid(),'value':42}
""")

    def test_native_extension_runs_from_retained_bytes_without_ambient_package_then_inspects(
        self,
    ):
        result = self.prepare(native_extensions=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        via_uv = self.source.read_bytes()
        self.source.unlink()
        result = self.prepare(native_extensions=True, resolved=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.source.read_bytes(), via_uv)
        manifest = json.loads(self.source.read_text().splitlines()[1][2:])
        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(manifest["extensions"][0]["name"], "markupsafe._speedups")
        shutil.rmtree(self.project)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        data = json.loads(result.stdout)["data"]
        value = data["workflow"]["tasks"]["produce"]["outputs"]["result"]["result"][
            "payload"
        ]["value"]["entries"]
        self.assertEqual(value["escaped"]["value"], "&lt;&amp;")
        self.assertEqual(value["native"]["value"], "&lt;&amp;")
        self.assertEqual(value["value"]["decimal"], "42")
        self.assertEqual(value["module"]["value"], "markupsafe._speedups")
        self.assertTrue(value["backing"]["value"].startswith("/proc/self/fd/"))
        self.source.unlink()
        inspected = self.call("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], data)
        replayed = self.call()
        self.assertEqual(replayed.returncode, 0, replayed.stdout + replayed.stderr)
        self.assertEqual(json.loads(replayed.stdout)["data"], data)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                1,
            )
            construction = json.loads(
                connection.execute("SELECT body FROM constructions").fetchone()[0]
            )
            environment = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (construction["bindings"]["environment_id"],),
                ).fetchone()[0]
            )
        extension = next(
            item
            for item in environment["dependency_files"]
            if item["role"] == "PREPARED_NATIVE_EXTENSION"
        )
        self.assertEqual(extension["digest"], manifest["extensions"][0]["digest"])
        self.assertEqual(extension["size_bytes"], "44048")
        self.observations.append(
            dict(
                case=self.id(),
                provenance=self.provenance,
                native_value=value,
                prepared_manifest=manifest,
            )
        )

    def isolated(self, code, *arguments):
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import sys;sys.path.insert(0,sys.argv.pop(1));" + code,
                str(ROOT / "python"),
                *map(str, arguments),
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.observations.append(
            dict(
                case=self.id(),
                scope="ISOLATED_ADMISSION_CONTROL",
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        return result

    def test_native_dependency_yaml_preparation_uses_the_same_native_worker(self):
        yaml = self.project / "workflow.yaml"
        yaml.write_text(
            "schema_version: 1\ndag_id: native\nproducers:\n  produce:\n    callable: tasks.produce\n"
        )
        argv = [
            sys.executable,
            "-I",
            "-S",
            "-c",
            'import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module("flow_sdk.prepare",run_name="__main__")',
            str(ROOT / "python"),
            "--yaml",
            str(yaml),
            "--native-executable",
            str(self.flow),
            "--profile",
            str(self.profile),
            "--candidate-profile",
            "--module",
            "tasks",
            str(self.tasks),
            "--dependency-wheel",
            str(self.wheel),
            self.provenance["wheel_sha256"],
            "--native-extensions",
            "--resolved-wheels",
            "--uv",
            "/nonexistent/uv",
            "--out",
            str(self.source),
        ]
        result = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            timeout=30,
            env={"PATH": "/nonexistent"},
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        shutil.rmtree(self.project)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        value = json.loads(result.stdout)["data"]["workflow"]["tasks"]["produce"][
            "outputs"
        ]["result"]["result"]["payload"]["value"]["entries"]
        self.assertEqual(value["native"]["value"], "&lt;&amp;")
        self.assertEqual(value["module"]["value"], "markupsafe._speedups")
        self.observations.append(dict(case=self.id(), native_yaml_value=value))

    def test_native_flag_is_explicit_and_existing_hard_source_cap_still_refuses(self):
        for resolved in (False, True):
            with self.subTest(resolved=resolved):
                rejected = self.prepare(resolved=resolved)
                self.assertNotEqual(rejected.returncode, 0)
                self.assertIn("UNSUPPORTED_PREPARED_DEPENDENCY_FILE", rejected.stderr)
                self.assertFalse(self.source.exists())
        self.tasks.write_text(
            self.tasks.read_text() + "\nPAD=" + repr("x" * 400000) + "\n"
        )
        rejected = self.prepare(native_extensions=True)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("PREPARED_PROJECT_LIMIT", rejected.stderr)
        self.assertFalse(self.source.exists())
        self.observations.append(
            dict(
                case=self.id(),
                native_option_required=True,
                hard_source_limit_refused=True,
            )
        )

    def compile_task(self):
        prepared_result = self.prepare(native_extensions=True)
        self.assertEqual(prepared_result.returncode, 0, prepared_result.stderr)
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        ref = json.loads(compiled.stdout)["data"]["definition_ref"]
        self.source.unlink()
        return dict(
            schema_version=1,
            command_id="command:r128:" + "c" * 32,
            workspace=ref["workspace"],
            operation="run",
            arguments=dict(
                construction_id=ref["construction_id"],
                construction_request_digest=ref["construction_request_digest"],
                task_path="produce",
            ),
            profile_id=ref["profile_id"],
            trust_grants=[],
            expected_incarnation=ref["incarnation"],
        )

    def pause_task(self, command):
        path = self.root / "paused-task.json"
        path.write_text(json.dumps(dict(command=command, interpreter=sys.executable)))
        process = subprocess.Popen(
            [
                str(self.task_driver),
                "before-task-execute",
                str(self.workspace),
                str(self.profile),
                str(path),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)

        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout], [], [], 15)[0])
        line = process.stdout.readline()
        self.assertTrue(
            line,
            process.stderr.read() if process.poll() is not None else "no readiness",
        )
        ready = json.loads(line)
        self.assertEqual(ready["state"], "TASK_FRAME_WITHHELD")
        pid = int(ready["process"]["pid"])
        children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
        self.assertEqual(len(children), 1)
        worker = int(children[0])
        handle = os.pidfd_open(worker)
        self.addCleanup(os.close, handle)
        maps = Path(f"/proc/{worker}/maps").read_text()
        self.assertNotIn("rustflow-native-", maps)
        self.assertNotIn("markupsafe", maps)
        self.observations.append(
            dict(
                case=self.id(),
                event="NATIVE_NOT_MAPPED_BEFORE_TASK_FRAME",
                ready=ready,
                worker=worker,
            )
        )
        return process, handle

    def test_native_initialization_waits_for_permission_and_normal_exit_reclaims_backing(
        self,
    ):
        command = self.compile_task()
        process, handle = self.pause_task(command)
        output, error = process.communicate(input="release\n", timeout=15)
        self.assertEqual(process.returncode, 0, error)
        self.assertEqual(json.loads(output)["execution_observed"], "SUCCEEDED")
        self.assertTrue(select.select([handle], [], [], 5)[0])
        self.observations.append(
            dict(
                case=self.id(),
                event="AUTHORIZED_NATIVE_TASK_EXIT",
                stdout=output,
                stderr=error,
                worker_pidfd_dead=True,
            )
        )

    def test_denied_trust_and_owner_death_before_permission_never_map_native_image(
        self,
    ):
        result = self.prepare(native_extensions=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        denied = self.call(trust=False)
        self.assertNotEqual(denied.returncode, 0)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
        self.source.unlink()
        command = self.compile_task()
        process, handle = self.pause_task(command)
        process.kill()
        process.communicate(timeout=10)
        self.assertTrue(select.select([handle], [], [], 10)[0])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
        self.observations.append(
            dict(
                case=self.id(),
                event="OWNER_DEATH_BEFORE_NATIVE_FRAME",
                worker_pidfd_dead=True,
            )
        )

    def test_native_descriptor_exact_and_one_short_are_not_an_extra_allowance(self):
        for count in (4, 5):
            if count == 5:
                self.setUp()
            profile = json.loads(self.profile.read_bytes())
            profile.pop("profile_id")
            profile["limits"]["live_descriptors"] = str(count)
            profile["profile_id"] = content_id("profile", profile)
            self.profile.write_text(json.dumps(profile))
            self.workspace = self.root / f"descriptors-{count}"
            result = subprocess.run(
                [
                    str(self.flow),
                    "init",
                    "--workspace",
                    str(self.workspace),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--intent",
                    "command:r128:" + "a" * 32,
                    "--json",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            prepared_result = self.prepare(native_extensions=True)
            self.assertEqual(prepared_result.returncode, 0, prepared_result.stderr)
            result = self.call()
            if count == 4:
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(
                    json.loads(result.stdout)["error"]["code"], "RESOURCE_LIMIT"
                )
            else:
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            with database(self.workspace / "metadata.sqlite") as connection:
                completions = connection.execute(
                    "SELECT count(*) FROM task_completions"
                ).fetchone()[0]
            self.assertEqual(completions, 0 if count == 4 else 1)
            self.observations.append(
                dict(
                    case=self.id(),
                    descriptors=count,
                    selected_profile=profile,
                    native_completions=completions,
                )
            )

    def test_clean_offline_install_and_relocated_interpreter_source_ignore_ambient_hooks(
        self,
    ):
        env = self.root / "clean-install"
        requirements = self.root / "requirements.txt"
        requirements.write_text(
            self.wheel.as_uri()
            + " --hash=sha256:"
            + self.provenance["wheel_sha256"]
            + "\n"
        )
        commands = [
            ["uv", "--offline", "venv", "--python", sys.executable, str(env)],
            [
                "uv",
                "--offline",
                "--cache-dir",
                str(self.root / "empty-cache"),
                "pip",
                "install",
                "--no-index",
                "--require-hashes",
                "--only-binary",
                ":all:",
                "--python",
                str(env / "bin/python"),
                "-r",
                str(requirements),
            ],
        ]
        for argv in commands:
            installed = subprocess.run(argv, capture_output=True, text=True, timeout=30)
            self.observations.append(
                dict(
                    case=self.id(),
                    scope="EXPLICIT_CLEAN_OFFLINE_INSTALL",
                    argv=argv,
                    exit_code=installed.returncode,
                    stdout=installed.stdout,
                    stderr=installed.stderr,
                )
            )
            self.assertEqual(installed.returncode, 0, installed.stderr)
        site = env / "lib/python3.13/site-packages"
        self.assertTrue((site / "markupsafe").is_dir())
        ambient_marker = self.root / "ambient-hook"
        sdk = self.root / "installed-sdk"
        shutil.copytree(ROOT / "python/flow_sdk", sdk / "flow_sdk")
        self.source = self.root / "prepared-native.rfpy"
        argv = [
            str(env / "bin/python"),
            "-I",
            "-S",
            "-c",
            'import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module("flow_sdk.prepare",run_name="__main__")',
            str(sdk),
            "--entry",
            str(self.entry),
            "--module",
            "tasks",
            str(self.tasks),
            "--dependency-wheel",
            str(self.wheel),
            self.provenance["wheel_sha256"],
            "--native-extensions",
            "--out",
            str(self.source),
        ]
        prepared_result = subprocess.run(
            argv, capture_output=True, text=True, timeout=30
        )
        self.assertEqual(prepared_result.returncode, 0, prepared_result.stderr)
        # Explicit uv preparation may probe its selected environment. Introduce
        # ambient hook bait only after that authorized installation boundary.
        (site / "sitecustomize.py").write_text(
            f'import pathlib;pathlib.Path({str(ambient_marker)!r}).write_text("hook")\n'
        )
        (site / "ambient.pth").write_text(
            f'import pathlib;pathlib.Path({str(ambient_marker)!r}).write_text("pth")\n'
        )
        positive = subprocess.run(
            [
                str(env / "bin/python"),
                "-I",
                "-c",
                'import markupsafe._speedups;print(markupsafe._speedups._escape_inner("<&"))',
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(positive.returncode, 0, positive.stderr)
        self.assertTrue(ambient_marker.exists())
        ambient_marker.unlink()
        # Execution must use retained bytes, never this otherwise usable install.
        shutil.rmtree(site / "markupsafe")
        shutil.rmtree(self.project)
        shutil.rmtree(sdk)
        relocated = self.root / "relocated"
        relocated.mkdir()
        shutil.move(str(env), relocated / "python-environment")
        shutil.move(str(self.source), relocated / "entry.rfpy")
        self.source = relocated / "entry.rfpy"
        relocated_interpreter = relocated / "python-environment/bin/python"
        self.environment["PYTHONPATH"] = str(site)
        result = self.call(interpreter=str(relocated_interpreter))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(ambient_marker.exists())
        data = json.loads(result.stdout)["data"]
        self.source.unlink()
        inspected = self.call("inspect", interpreter="/nonexistent")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], data)
        replay = self.call(interpreter=str(relocated_interpreter))
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], data)
        self.observations.append(
            dict(
                case=self.id(),
                scope="RELOCATED_CLEAN_PREPARED_ENVIRONMENT",
                interpreter=str(relocated_interpreter),
                ambient_hook_control=positive.stdout,
                retained_result=data["workflow"]["tasks"]["produce"]["outputs"],
            )
        )

    def test_owner_death_after_native_load_reclaims_backing_without_fabricated_completion(
        self,
    ):
        marker = self.root / "native-body-entered"
        text = self.tasks.read_text().replace(
            "    return {'escaped':",
            f"    from pathlib import Path\n    import time\n    Path({str(marker)!r}).write_text('loaded')\n    time.sleep(60)\n    return {{'escaped':",
        )
        self.tasks.write_text(text)
        result = self.prepare(native_extensions=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        process = subprocess.Popen(
            self.argv(),
            env=self.environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)

        self.addCleanup(cleanup)
        deadline = time.monotonic() + 15
        while (
            not marker.exists()
            and process.poll() is None
            and time.monotonic() < deadline
        ):
            time.sleep(0.02)
        self.assertTrue(
            marker.exists(),
            process.communicate(timeout=5)
            if process.poll() is not None
            else "native body did not start",
        )
        # Processes may have been spawned by another coordinator thread. Walk
        # only this controller's descendants, including each thread's children.
        pending = [process.pid]
        seen = set()
        descendants = []
        while pending:
            parent = pending.pop()
            if parent in seen:
                continue
            seen.add(parent)
            self.assertLessEqual(len(seen), 32)
            for thread in Path(f"/proc/{parent}/task").iterdir():
                pending.extend(
                    int(value) for value in (thread / "children").read_text().split()
                )
            if parent != process.pid:
                descendants.append(parent)
        native = []
        for worker in descendants:
            maps = Path(f"/proc/{worker}/maps").read_text()
            if "rustflow-native-markupsafe._speedups" in maps:
                native.append(worker)
        self.assertEqual(len(native), 1)
        handle = os.pidfd_open(native[0])
        self.addCleanup(os.close, handle)
        process.kill()
        output, error = process.communicate(timeout=10)
        self.assertTrue(select.select([handle], [], [], 10)[0])
        self.assertFalse(Path(f"/proc/{native[0]}/fd").exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
        self.observations.append(
            dict(
                case=self.id(),
                event="OWNER_DEATH_AFTER_NATIVE_MAPPING",
                worker=native[0],
                worker_pidfd_dead=True,
                worker_fd_directory_gone=True,
                stdout=output,
                stderr=error,
            )
        )

    def test_manifest_elf_runtime_table_and_v1_compatibility_controls(self):
        result = self.prepare(native_extensions=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        script = r"""
import copy,hashlib,json,struct
from flow_sdk._prepared import _members
from flow_sdk._native import validate_elf
manifest=json.loads(open(sys.argv[1]).read().splitlines()[1][2:])
_members(manifest,'fixture')
extension=manifest['extensions'][0]
resource=next(item for item in manifest['resources'] if item['path']==extension['path'])
image=bytes.fromhex(resource['hex'])
validate_elf(image,extension['name'])
checks=[]
def rejects(label,call):
    try:call()
    except ValueError as error:checks.append({'case':label,'error':str(error)})
    else:raise AssertionError(label)
for key,value in [('name','tasks'),('path','../image.so'),('digest','sha256:'+'0'*64)]:
    candidate=copy.deepcopy(manifest);candidate['extensions'][0][key]=value
    rejects(key,lambda:_members(candidate,'fixture'))
candidate=copy.deepcopy(manifest);candidate['python']['abi']='wrong'
rejects('ABI',lambda:_members(candidate,'fixture'))
candidate=copy.deepcopy(manifest);candidate['modules']=[item for item in candidate['modules'] if item['name']!='markupsafe']
rejects('parent',lambda:_members(candidate,'fixture'))
candidate=copy.deepcopy(manifest)
candidate['resources'].append(dict(path='undeclared.so',hex='00',digest='sha256:'+hashlib.sha256(b'\0').hexdigest()))
rejects('undeclared native',lambda:_members(candidate,'fixture'))
shoff=struct.unpack_from('<Q',image,40)[0];shnum=struct.unpack_from('<H',image,60)[0]
for index in range(shnum):
    section=struct.unpack_from('<IIQQQQIIQQ',image,shoff+index*64)
    if section[1]==6:
        candidate=bytearray(image);struct.pack_into('<Q',candidate,shoff+index*64+24,section[4]+16)
        rejects('section/runtime disagreement',lambda:validate_elf(bytes(candidate),extension['name']))
phoff=struct.unpack_from('<Q',image,32)[0];phnum=struct.unpack_from('<H',image,56)[0]
programs=[struct.unpack_from('<IIQQQQQQ',image,phoff+i*56) for i in range(phnum)]
dynamic=next(item for item in programs if item[0]==2)
note=next(index for index,item in enumerate(programs) if item[0]==4)
candidate=bytearray(image)
struct.pack_into('<IIQQQQQQ',candidate,phoff+note*56,1,4,dynamic[2],dynamic[3],dynamic[3],16,16,4096)
rejects('partial LOAD metadata overlap',lambda:validate_elf(bytes(candidate),extension['name']))
candidate=bytearray(image);struct.pack_into('<H',candidate,18,183)
rejects('architecture',lambda:validate_elf(bytes(candidate),extension['name']))
for index in range(phnum):
    program=struct.unpack_from('<IIQQQQQQ',image,phoff+index*56)
    if program[0]==2:
        for position in range(program[2],program[2]+program[5],16):
            if struct.unpack_from('<q',image,position)[0]==1:
                for tag in [29,0x7ffffffd,0x7fffffff,0x6ffffefc]:
                    candidate=bytearray(image);struct.pack_into('<q',candidate,position,tag)
                    rejects('runtime loading tag '+hex(tag),lambda:validate_elf(bytes(candidate),extension['name']))
                break
rejects('initializer',lambda:validate_elf(image,'markupsafe.other'))
for suffix in ['.pyd','.dll','.dylib']:
    candidate=copy.deepcopy(manifest);candidate['schema_version']=1;candidate.pop('extensions');candidate['python'].pop('platform')
    candidate['resources']=[dict(path='opaque'+suffix,hex='00',digest='sha256:'+hashlib.sha256(bytes([0])).hexdigest())]
    _members(candidate,'fixture')
print(json.dumps(dict(rejections=checks,v1_resource_compatibility=['.pyd','.dll','.dylib'])))
"""
        result = self.isolated(script, self.source)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertGreaterEqual(len(json.loads(result.stdout)["rejections"]), 12)

    def test_failed_dynamic_load_reuses_one_sealed_backing_and_refuses_replacement(
        self,
    ):
        result = self.prepare(native_extensions=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        script = r"""
import hashlib,importlib.util,json,os,struct
from flow_sdk import _native
manifest=json.loads(open(sys.argv[1]).read().splitlines()[1][2:])
entry=manifest['extensions'][0]
resource=next(item for item in manifest['resources'] if item['path']==entry['path'])
data=bytearray.fromhex(resource['hex'])
shoff=struct.unpack_from('<Q',data,40)[0];count=struct.unpack_from('<H',data,60)[0]
sections=[struct.unpack_from('<IIQQQQIIQQ',data,shoff+i*64) for i in range(count)]
modified=False
for section in sections:
    if section[1]!=11:continue
    table=sections[section[6]]
    for position in range(section[4],section[4]+section[5],24):
        symbol,info,visibility,defined,_,_=struct.unpack_from('<IBBHQQ',data,position)
        begin=table[4]+symbol;end=data.find(b'\0',begin)
        if not defined and data[begin:end].startswith(b'Py'):
            data[begin:begin+2]=b'Qz';modified=True;break
assert modified
data=bytes(data);_native.validate_elf(data,entry['name'])
entry['digest']='sha256:'+hashlib.sha256(data).hexdigest()
finder=_native.NativeFinder(entry['digest'],[entry],{entry['path']:data})
origins=[];errors=[]
for _ in range(2):
    spec=finder.find_spec(entry['name']);origins.append(spec.origin)
    try:importlib.util.module_from_spec(spec)
    except ImportError as error:errors.append(str(error))
    else:raise AssertionError('undefined native symbol unexpectedly resolved')
assert origins[0]==origins[1] and len(_native._BACKINGS)==1
try:_native.NativeFinder('different-image',[entry],{entry['path']:data})
except ValueError as error:assert str(error)=='PREPARED_NATIVE_REPLACEMENT_REFUSED'
else:raise AssertionError('replacement admitted')
print(json.dumps(dict(pid=os.getpid(),errors=errors,backings=len(_native._BACKINGS),same_origin=True,replacement_refused=True)))
"""
        result = self.isolated(script, self.source)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        proof = json.loads(result.stdout)
        self.assertEqual(proof["backings"], 1)
        self.assertTrue(all("undefined symbol" in error for error in proof["errors"]))
        self.assertFalse(Path(f"/proc/{proof['pid']}/fd").exists())

    def test_required_native_semantics_preserve_matched_readers_and_refuse_crossed_stores(
        self,
    ):
        packet = json.loads(
            (
                ROOT / "qualification/progress/LF-T011/rf-a02-final-v2/receipt.json"
            ).read_bytes()
        )
        previous = next(
            item for item in packet["binaries"] if item["name"] == "flow-release"
        )
        archive = ROOT / previous["path"]
        self.assertEqual(
            hashlib.sha256(archive.read_bytes()).hexdigest(), previous["sha256"]
        )
        executable = self.root / "previous-flow"
        shutil.copyfile(archive, executable)
        executable.chmod(0o700)
        old_workspace = self.root / "old-workspace"
        result = subprocess.run(
            [
                str(executable),
                "init",
                "--workspace",
                str(old_workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        old_source = self.root / "old.py"
        old_source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef leaf(): return 42\nwith DAG('old') as workflow: leaf()\n"
        )
        old_run = [
            str(executable),
            "run",
            str(old_source),
            "--interpreter",
            sys.executable,
            "--trust-project",
            "--workspace",
            str(old_workspace),
            "--profile",
            str(self.profile),
            "--candidate-profile",
            "--intent",
            "command:r128:" + "b" * 32,
            "--json",
        ]
        result = subprocess.run(old_run, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        result = self.prepare(native_extensions=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        new = self.call()
        self.assertEqual(new.returncode, 0, new.stdout + new.stderr)

        def snapshot(workspace):
            return {
                str(path.relative_to(workspace)): hashlib.sha256(
                    path.read_bytes()
                ).hexdigest()
                for path in workspace.rglob("*")
                if path.is_file()
            }

        for reader, workspace in [
            (executable, self.workspace),
            (self.flow, old_workspace),
        ]:
            before = snapshot(workspace)
            result = subprocess.run(
                [
                    str(reader),
                    "inspect",
                    "--workspace",
                    str(workspace),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--intent",
                    "command:r128:" + "b" * 32,
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(
                json.loads(result.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
                result.stdout + result.stderr,
            )
            self.assertEqual(snapshot(workspace), before)
            self.observations.append(
                dict(
                    case=self.id(),
                    reader=str(reader),
                    workspace=str(workspace),
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                    store_unchanged=True,
                )
            )
        inspected = self.call("inspect")
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(
            json.loads(inspected.stdout)["data"], json.loads(new.stdout)["data"]
        )
        self.observations.append(
            dict(
                case=self.id(),
                old_reader=previous,
                old_old=True,
                new_new_native=True,
                crossed_refused=True,
            )
        )
