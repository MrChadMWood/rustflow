"""Passive ordinary planning, worker checks, and graph registration for dependencies."""

import unittest

from flow_sdk import _local_repair, _local_worker, local
from flow_sdk.authoring import DAG, AuthoringError, Output, TaskContext, TaskGroup, parameter, task


CONTEXT = {
    "module_name": __name__, "implementation_identity": "source",
    "environment_id": "environment", "policy_id": "policy", "resources": {},
}


@task
def upstream():
    raise AssertionError("planning ran a task body")


@task
def side():
    raise AssertionError("planning ran a task body")


@task(task_id="defaulted")
def shared_default():
    return 0


@task(outputs={"left": Output(), "right": Output()})
def paired():
    raise AssertionError("planning ran a task body")


@task(inputs={"value": upstream}, after=[side], infer_inputs=True)
def consumer(value, paired, defaulted=17, *, config, context: TaskContext):
    raise AssertionError("planning ran a task body")


@task(infer_inputs=True)
def infer(side):
    return side


@task(inputs={"value": "upstream"}, after=["side"], infer_inputs=False)
def explicit(value):
    return value


@task(inputs={"value": upstream}, infer_inputs=True)
def by_declaration(value):
    return value


@task(inputs={"upstream": "missing"}, infer_inputs=True)
def invalid(upstream):
    return upstream


@task(infer_inputs=False)
def accepts_input(upstream):
    return upstream


@task
def circular(circular):
    return circular


@task
def inner(upstream):
    return upstream


@task(inputs={"value": paired})
def missing_slot(value):
    return value


LOCAL = """\
from flow_sdk.local import task
infer_inputs = True

@task(inputs={"flag": alternate}, after=[gate])
def consume(flag, none, defaulted=17):
    assert flag is False and none is None and defaulted == 17
    return 42

@task
def alternate(): return False
@task
def flag(): return True
@task
def none(): return None
@task
def gate(): return None
@task
def defaulted(): return 99
"""


class DependencyAuthoring(unittest.TestCase):
    def test_local_plan_executor_and_static_verifier_share_the_resolved_bindings(self):
        _, tasks = local._plan(LOCAL)
        self.assertEqual(tasks["consume"], {
            "inputs": {"flag": "alternate", "none": "none"}, "after": ["gate"],
        })
        explicit = LOCAL.replace("infer_inputs = True", "").replace(
            'inputs={"flag": alternate}, after=[gate]',
            'inputs={"flag": "alternate", "none": "none"}, after=["gate"]',
        )
        self.assertEqual(local._plan(explicit)[1], tasks)
        declarations = sorted(local._task_entries(tasks), key=lambda item: item["name"])
        frame = {"version": 1, "original": LOCAL, "tasks": declarations}
        _local_repair._verify(local._encode(frame))
        next(entry for entry in declarations if entry["name"] == "consume")["inputs"] = {
            "flag": "flag", "none": "none",
        }
        with self.assertRaisesRegex(ValueError, "exact source declarations"):
            _local_repair._verify(local._encode(frame))
        worker = {"version": 1, "source": LOCAL, "task": "consume",
                  "inputs": {"flag": False, "none": None}}
        self.assertEqual(
            _local_worker._execute(*_local_worker._request(local._encode(worker))),
            {"version": 1, "status": "succeeded", "value": 42},
        )
        worker["inputs"]["defaulted"] = 99
        with self.assertRaisesRegex(ValueError, "does not match local plan"):
            _local_worker._request(local._encode(worker))

    def test_local_defaults_and_overrides(self):
        override = LOCAL.replace("infer_inputs = True", "infer_inputs = False").replace(
            "after=[gate]", "after=[gate], infer_inputs=True",
        )
        self.assertEqual(local._plan(override)[1], local._plan(LOCAL)[1])
        opt_out = LOCAL.replace('inputs={"flag": alternate}, after=[gate]',
                                'inputs={"flag": alternate, "none": gate, "defaulted": defaulted}, '
                                'after=[gate], infer_inputs=False')
        self.assertEqual(local._plan(opt_out)[1]["consume"]["inputs"], {
            "flag": "alternate", "none": "gate", "defaulted": "defaulted",
        })

    def test_local_refuses_invalid_or_unresolved_declarations_statically(self):
        for before, after, diagnostic in (
            ("infer_inputs = True", "", "needs exactly one input binding"),
            ("infer_inputs = True", "infer_inputs = 1", "literal Boolean"),
            ("after=[gate]", "after=[gate], infer_inputs=False", "needs exactly one input binding"),
            ('"flag": alternate', '"flag": missing', "unknown upstream"),
            ('"flag": alternate', '"flag": gate()', "direct task references"),
            ('"flag": alternate', '"flag": alternate, "flag": flag', "duplicate input"),
            ("after=[gate]", 'after=[gate, "gate"]', "duplicate upstream"),
            ("after=[gate]", "after=[consume]", "contains a cycle"),
            (
                "@task\ndef none():", '@task(inputs={"consume": consume})\ndef none(consume):',
                "contains a cycle",
            ),
            ("defaulted=17", "defaulted=gate()", "passive literals"),
            ("defaulted=17", "defaulted=17, *args", "explicit keyword bindings"),
            (
                "@task\ndef alternate():", "def alternate():", "unknown upstream",
            ),
        ):
            with self.subTest(after=after), self.assertRaisesRegex(ValueError, diagnostic):
                local._plan(LOCAL.replace(before, after))

    def test_local_inference_never_selects_a_named_output(self):
        source = """\
from flow_sdk.local import task
@task(infer_inputs=True)
def consume(pair): return pair
@task(outputs={"left": "json", "right": "json"})
def pair(): return {"left": False, "right": None}
"""
        with self.assertRaisesRegex(ValueError, "explicit output slot"):
            local._plan(source)
        _, tasks = local._plan(source.replace(
            "infer_inputs=True", 'infer_inputs=True, inputs={"pair": {"task": pair, "output": "left"}}',
        ))
        self.assertEqual(tasks["consume"]["input_slots"], {"pair": "left"})

    def test_graph_precedence_forward_paths_and_preserved_injection(self):
        with DAG("deps", infer_inputs=True, parameters={"config": 8}) as graph:
            pair = paired()
            consumer(paired=pair.output("right"), config=parameter("config"))
            infer()
            explicit()
            upstream()
            side()
            shared_default()
        definition = graph.definition(CONTEXT)
        bindings = {entry["path"]: entry["bindings"] for entry in definition["tasks"]}
        self.assertEqual(bindings["consumer"], {
            "value": {"kind": "output", "task_path": "upstream", "output_name": "result"},
            "paired": {"kind": "output", "task_path": "paired", "output_name": "right"},
            "defaulted": {"kind": "literal", "value": {"tag": "int", "decimal": "17"}},
            "config": {"kind": "parameter", "name": "config"},
        })
        self.assertEqual(bindings["infer"]["side"]["task_path"], "side")
        self.assertEqual(bindings["explicit"]["value"], bindings["consumer"]["value"])
        self.assertEqual({(edge["from_task"], edge["to_task"]) for edge in definition["edges"]
                          if edge["kind"] == "CONTROL"}, {("side", "consumer"), ("side", "explicit")})

    def test_graph_rejects_ambiguity_wrong_scope_and_cycles(self):
        with DAG("ambiguous") as graph:
            by_declaration()
            upstream()
            upstream()
        with self.assertRaisesRegex(AuthoringError, "ambiguous task reference"):
            graph.definition(CONTEXT)

        with DAG("invalid") as graph:
            invalid()
            upstream()
        with self.assertRaisesRegex(AuthoringError, "unknown upstream"):
            graph.definition(CONTEXT)

        with DAG("needs_slot") as graph:
            missing_slot()
            paired()
        with self.assertRaisesRegex(AuthoringError, "requires an explicit output"):
            graph.definition(CONTEXT)

        with DAG("foreign"):
            foreign = upstream()

        with DAG("local") as graph:
            with self.assertRaisesRegex(AuthoringError, "duplicate explicit input"):
                by_declaration(foreign)
            with self.assertRaises(AuthoringError):
                accepts_input(foreign)
        self.assertEqual(graph.definition(CONTEXT)["tasks"], [])

        with DAG("no_inference") as graph:
            with self.assertRaisesRegex(AuthoringError, "input binding"):
                circular()
        with DAG("cycle", infer_inputs=True) as graph:
            circular()
        with self.assertRaisesRegex(AuthoringError, "contains a cycle"):
            graph.definition(CONTEXT)
        with DAG("override", infer_inputs=True):
            upstream()
            with self.assertRaisesRegex(AuthoringError, "input binding"):
                accepts_input()
        with DAG("opt_in") as graph:
            infer()
            side()
        self.assertEqual(graph.definition(CONTEXT)["tasks"][0]["bindings"]["side"]["task_path"],
                         "side")

    def test_graph_group_boundary_uses_forward_inferred_edges(self):
        with DAG("groups", infer_inputs=True) as graph:
            with TaskGroup("group") as group:
                inner()
                upstream()
            side() >> group
        definition = graph.definition(CONTEXT)
        self.assertEqual({(edge["from_task"], edge["to_task"]) for edge in definition["edges"]},
                         {("group/upstream", "group/inner"), ("side", "group/upstream")})
