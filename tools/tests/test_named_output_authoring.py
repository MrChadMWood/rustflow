"""Named output and input provenance at the SDK Definition boundary."""

from hashlib import sha256
from types import ModuleType
import unittest

from flow_sdk.authoring import AuthoringError, definition_from_module


SOURCE = """\
from flow_sdk import DAG, Output, task

@task(outputs={"right": Output(codec="json"), "left": Output(codec="json")})
def producer():
    return {"left": False, "right": 20}

@task
def consumer(payload):
    return payload + 22

with DAG("named_example") as workflow:
    consumer(payload=producer()["right"])
"""


def definition(source):
    module = ModuleType("named_example")
    exec(compile(source, "named_example.py", "exec"), module.__dict__)
    context = {
        "module_name": module.__name__,
        "implementation_identity": f"source_snapshot:sha256:{sha256(source.encode()).hexdigest()}",
        "environment_id": "environment:sha256:" + "2" * 64,
        "policy_id": "policy:sha256:" + "3" * 64,
        "resources": {
            "workers": "1",
            "cpu_units": "1",
            "memory_bytes": "1000",
            "staging_bytes": "0",
            "log_bytes": "0",
            "external": {},
        },
    }
    return definition_from_module(module, context), context


class NamedOutputAuthoring(unittest.TestCase):
    def test_normalizes_required_json_slots_and_exact_keyword_binding(self):
        for slot in ("right", "left"):
            with self.subTest(slot=slot):
                source = SOURCE.replace('producer()["right"]', f'producer()["{slot}"]')
                result, context = definition(source)
                producer, consumer = result["tasks"]
                self.assertEqual(producer["path"], "producer")
                self.assertEqual(consumer["path"], "consumer")
                self.assertEqual(producer["bindings"], {})
                self.assertEqual(
                    producer["outputs"],
                    [
                        {
                            "name": name,
                            "codec": "json",
                            "codec_version": "1",
                            "optional": False,
                            "managed": True,
                            "schema_id": None,
                        }
                        for name in ("left", "right")
                    ],
                )
                self.assertEqual(
                    consumer["bindings"],
                    {
                        "payload": {
                            "kind": "output",
                            "task_path": "producer",
                            "output_name": slot,
                        }
                    },
                )
                self.assertEqual(
                    result["edges"],
                    [
                        {
                            "kind": "DATA",
                            "from_task": "producer",
                            "output_name": slot,
                            "to_task": "consumer",
                            "input_name": "payload",
                        }
                    ],
                )
                for entry in (producer, consumer):
                    self.assertEqual(
                        entry["implementation"],
                        {
                            "kind": "python",
                            "module": "named_example",
                            "qualname": f"{entry['path']}.__wrapped__",
                            "source_identity": context["implementation_identity"],
                            "environment_id": context["environment_id"],
                        },
                    )
                self.assertNotIn("assets", result)

    def test_named_producer_has_no_default_result_alias(self):
        with self.assertRaises(AuthoringError):
            definition(SOURCE.replace('producer()["right"]', 'producer()["result"]'))
