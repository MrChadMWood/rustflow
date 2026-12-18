"""Boundary checks for inputs and artifact batches on the local worker pipe."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

from flow_sdk import _local_worker


_SOURCE = """\
from flow_sdk.local import task

@task
def root():
    return None

@task(inputs={"value": "root"})
def echo(value):
    return value
"""

_FAILED = {"version": 1, "status": "failed"}
_ASSETS = ["ns:a", "ns:b", "ns:c", "ns:d"]


def _frame(**changes):
    message = {"version": 1, "source": _SOURCE, "task": "echo", "inputs": {"value": None}}
    message.update(changes)
    return json.dumps(message).encode()


def _run(raw):
    return _local_worker._execute(*_local_worker._request(raw))


def _run_subprocess(raw):
    return subprocess.run(
        [sys.executable, "-B", "-m", "flow_sdk._local_worker"],
        cwd=Path(_local_worker.__file__).resolve().parent.parent,
        input=raw, capture_output=True, timeout=10,
    )


def _multi_frame(body, assets=_ASSETS, *, parameters=(), **changes):
    source = "from flow_sdk.local import task\n\n"
    binding = ""
    if parameters:
        source += "@task\ndef gate():\n    return None\n\n"
        binding = f"inputs={dict.fromkeys(parameters, 'gate')!r}, "
    return _frame(**{
        "source": source + f"@task({binding}assets={assets[::-1]!r})\n"
                  f"def produce({', '.join(parameters)}):\n    {body}\n",
        "task": "produce", "inputs": {}, "artifacts": True,
        "materialization_assets": assets, **changes,
    })


def _pair_frame(body, *, declared=_ASSETS):
    return dict(
        version=1,
        source="from flow_sdk.local import task\n"
               f"@task(assets={declared[::-1]!r}, subsettable=True)\n"
               f"def produce(*, requested_assets):\n    {body}\n",
        task="produce", inputs={}, artifacts=True, requested_assets=["ns:b", "ns:d"],
    )


def _two_input_frame(body, first=False, second=None, *, assets=_ASSETS, after=None):
    frame = json.loads(_multi_frame(
        body, assets, parameters=("seed", "other"), inputs={"seed": first, "other": second},
    ))
    frame["source"] = frame["source"].replace("'other': 'gate'", "'other': 'second'")
    frame["source"] += "\n@task\ndef second():\n    return None\n"
    if after is not None:
        frame["source"] += f"\n@task(after={after!r})\ndef follow():\n    return None\n"
    return frame


class ArtifactWorkerTests(unittest.TestCase):
    def test_mixed_worker_requires_exact_marker_and_bounded_bytes(self):
        assets = _ASSETS[:2]
        for empty, byte in (assets, assets[::-1]):
            for data in (b"", b"\x00\xff", b"x" * 2048):
                body = f"return {{{byte!r}: {data!r}, {empty!r}: COMPLETED_EMPTY}}"
                frame = _multi_frame(body, assets, empty_asset=empty).replace(
                    b"import task", b"import task, COMPLETED_EMPTY"
                )
                with self.subTest(empty=empty, length=len(data)):
                    reply = _run_subprocess(frame)
                    self.assertEqual((reply.returncode, reply.stderr), (0, b""))
                    self.assertEqual(json.loads(reply.stdout), {
                        "version": 1, "status": "mixed", "asset": byte, "empty_asset": empty,
                        "value": {"bytes_hex": data.hex()},
                    })

        for body in (
            "return None",
            "return COMPLETED_EMPTY",
            "return {'ns:a': b'', 'ns:b': b''}",
            "return {'ns:a': None, 'ns:b': b''}",
            "return {'ns:a': type('Marker', (), {'__eq__': lambda self, other: True})(), 'ns:b': b''}",
            "return {'ns:a': b'', 'ns:b': COMPLETED_EMPTY}",
            "return dict.fromkeys(('ns:a', 'ns:b'), COMPLETED_EMPTY)",
            "return {'ns:a': COMPLETED_EMPTY}",
            "return {'ns:a': COMPLETED_EMPTY, 'ns:c': b''}",
            "return {'ns:a': COMPLETED_EMPTY, 'ns:b': b'', 'ns:c': b''}",
            "return {'ns:a': COMPLETED_EMPTY, 'ns:b': b'x' * 2049}",
            "return {'ns:a': COMPLETED_EMPTY, 'ns:b': bytearray()}",
            "return {'ns:a': COMPLETED_EMPTY, 'ns:b': type('Data', (bytes,), {})(b'')}",
            "return {'ns:a': COMPLETED_EMPTY, type('Key', (str,), {})('ns:b'): b''}",
            "return type('Outputs', (dict,), {})({'ns:a': COMPLETED_EMPTY, 'ns:b': b''})",
            "raise ValueError('discard private details')",
            "from flow_sdk.local import RetryTask; raise RetryTask()",
        ):
            frame = _multi_frame(body, assets, empty_asset="ns:a").replace(
                b"import task", b"import task, COMPLETED_EMPTY"
            )
            with self.subTest(body=body):
                response = _run_subprocess(frame)
                self.assertEqual((response.returncode, response.stderr), (0, b""))
                self.assertEqual(json.loads(response.stdout), _FAILED)

    def test_mixed_worker_loss_does_not_reply_with_a_known_failure(self):
        for body in ("raise SystemExit(3)", "import os; os._exit(39)"):
            with self.subTest(body=body):
                response = _run_subprocess(_multi_frame(body, _ASSETS[:2], empty_asset="ns:a"))
                self.assertNotEqual(response.returncode, 0)
                self.assertEqual((response.stdout, response.stderr), (b"", b""))

    def test_mixed_worker_refuses_invalid_frames_before_execution(self):
        frame = json.loads(_multi_frame("import os; os._exit(39)", _ASSETS[:2], empty_asset="ns:a"))
        source = frame["source"]
        for invalid in (
            {**frame, "artifacts": False}, {**frame, "artifacts": 1},
            {**frame, "inputs": {"value": None}}, {**frame, "task": "other"},
            {**frame, "completed_empty": True}, {**frame, "requested_asset": "ns:a"},
            {**frame, "requested_assets": _ASSETS[:2]},
            {**frame, "source": source + "\n@task\ndef extra():\n    return None\n"},
            {**frame, "source": source.replace("@task(assets", "@task(retry={'delay_ms': 1}, assets")},
            {key: value for key, value in frame.items() if key != "materialization_assets"},
            *({**frame, "empty_asset": value} for value in (None, True, ["ns:a"], "ns:c")),
            *({**frame, "materialization_assets": value} for value in (
                None, ["ns:a"], ["ns:b", "ns:a"], ["ns:a", "ns:a"], _ASSETS[:3], ["ns:a", "ns:c"],
            )),
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    _local_worker._request(json.dumps(invalid).encode())

    def test_subset_injects_selected_key_and_accepts_only_bounded_exact_bytes(self):
        for expression, value in (
            ("requested_asset.encode()", b"ns:b"), ("b''", b""), ("b'x' * 2048", b"x" * 2048),
            ("False", None), ("None", None), ("{'ns:b': b'x'}", None),
            ("b'x' * 2049", None), ("bytearray(b'x')", None),
            ("type('Payload', (bytes,), {})(b'x')", None),
        ):
            frame = _frame(
                source="from flow_sdk.local import task\n"
                "@task(assets=['ns:b', 'ns:a'], subsettable=True)\n"
                f"def produce(requested_asset):\n    return {expression}\n",
                task="produce", inputs={}, artifacts=True, requested_asset="ns:b",
            )
            with self.subTest(expression=expression):
                response = _run_subprocess(frame)
                self.assertEqual((response.returncode, response.stderr), (0, b""))
                expected = _FAILED if value is None else {
                    "version": 1, "status": "succeeded", "value": {"bytes_hex": value.hex()},
                }
                self.assertEqual(json.loads(response.stdout), expected)

    def test_subset_worker_refuses_forged_or_ordinary_frames_before_task_execution(self):
        source = (
            "from flow_sdk.local import task\n"
            "@task(assets=['ns:a', 'ns:b'], subsettable=True)\n"
            "def produce(requested_asset):\n    import os; os._exit(39)\n"
        )
        frame = dict(version=1, source=source, task="produce", inputs={}, artifacts=True)
        selected = {**frame, "requested_asset": "ns:b"}
        follower = "\n@task(after=['produce'])\ndef follow():\n    import os; os._exit(39)\n"
        for invalid in (
            frame,
            {**frame, "materialization_assets": ["ns:a", "ns:b"]},
            {**frame, "source": source + follower, "task": "follow"},
            {**selected, "source": source + follower},
            {**selected, "source": source.replace(", subsettable=True", "").replace("requested_asset)", ")")},
            {**selected, "source": source.replace("subsettable=True", "subsettable=True, retry={'delay_ms': 1}")},
            {**selected, "inputs": {"requested_asset": None}},
            {**selected, "task": "other"},
            {**selected, "artifacts": False},
            {**selected, "materialization_assets": ["ns:a", "ns:b"]},
            *({**selected, "requested_asset": value} for value in (None, ["ns:b"], "ns:c", True)),
        ):
            with self.subTest(invalid=invalid):
                response = _run_subprocess(json.dumps(invalid).encode())
                self.assertEqual((response.returncode, response.stdout, response.stderr), (2, b"", b""))

    def test_exact_bytes_in_and_out_including_empty_and_limit(self):
        for text in ("", "000aff", "00ff" * 1024):
            wire = {"bytes_hex": text}
            request = _local_worker._request(_frame(inputs={"value": wire}, artifacts=True))
            self.assertIs(type(request[2]["value"]), bytes)
            self.assertEqual(request[2]["value"].hex(), text)
            self.assertEqual(
                _local_worker._execute(*request),
                {"version": 1, "status": "succeeded", "value": wire},
            )

    def test_pair_injects_sorted_list_and_reuses_exact_batch_reply(self):
        for body, outputs in (
            ("assert type(requested_assets) is list and requested_assets == ['ns:b', 'ns:d']\n"
             "    return {requested_assets[1]: b'', requested_assets[0]: b'x' * 2048}",
             {"ns:b": {"bytes_hex": "78" * 2048}, "ns:d": {"bytes_hex": ""}}),
            ("return b'x'", None),
            ("return {'ns:b': b'x'}", None),
            ("return {'ns:b': b'', 'ns:d': b'', 'ns:a': b''}", None),
            ("return {'ns:b': b'x', 'ns:a': b''}", None),
            ("return {'ns:b': b'x' * 1025, 'ns:d': b'x' * 1024}", None),
            ("return {'ns:b': b'', 'ns:d': bytearray()}", None),
            ("return {'ns:b': b'', type('Key', (str,), {})('ns:d'): b''}", None),
            ("return type('Outputs', (dict,), {})(dict.fromkeys(requested_assets, b''))", None),
            ("requested_assets[1] = 'ns:a'; return dict.fromkeys(requested_assets, b'')", None),
            ("from flow_sdk.local import RetryTask; raise RetryTask()", None),
        ):
            with self.subTest(body=body):
                response = _run_subprocess(json.dumps(_pair_frame(body)).encode())
                self.assertEqual((response.returncode, response.stderr), (0, b""))
                expected = _FAILED if outputs is None else {
                    "version": 1, "status": "succeeded", "outputs": outputs,
                }
                self.assertEqual(json.loads(response.stdout), expected)

    def test_pair_worker_refuses_invalid_frames_before_body(self):
        body = "import os; os._exit(39)"
        pair = _pair_frame(body)
        source = pair["source"]
        for invalid in (
            {**pair, "requested_asset": "ns:b"},
            {**pair, "requested_asset": None},
            {**pair, "materialization_assets": ["ns:b", "ns:d"]},
            {**pair, "materialization_assets": None},
            {**pair, "inputs": {"requested_assets": None}},
            {**pair, "task": "other"},
            {**pair, "artifacts": False},
            {**pair, "source": source.replace("requested_assets", "requested_asset")},
            {**pair, "source": source + "\n@task\ndef extra():\n    return None\n"},
            _pair_frame(body, declared=["ns:b", "ns:d"]),
            {key: value for key, value in pair.items() if key != "requested_assets"},
            *({**pair, "requested_assets": value} for value in (
                None, True, "ns:b", ["ns:b"], ["ns:b", "ns:b"], ["ns:d", "ns:b"],
                ["ns:b", "ns:z"], ["ns:b", []], ["ns:a", "ns:b", "ns:c"],
            )),
        ):
            with self.subTest(invalid=invalid):
                response = _run_subprocess(json.dumps(invalid).encode())
                self.assertEqual((response.returncode, response.stdout, response.stderr), (2, b"", b""))

    def test_opt_in_is_exact_boolean_and_required_for_input(self):
        inputs = {"value": {"bytes_hex": "abcd"}}
        for flags in ({}, {"artifacts": False}, {"artifacts": None}, {"artifacts": 1}):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                _local_worker._request(_frame(inputs=inputs, **flags))
        for value in (False, 0, None):
            for flags in ({}, {"artifacts": False}, {"artifacts": True}):
                with self.subTest(value=value, flags=flags):
                    reply = _run(_frame(inputs={"value": value}, **flags))
                    self.assertEqual(reply["status"], "succeeded")
                    self.assertIs(type(reply["value"]), type(value))
                    self.assertEqual(reply["value"], value)

    def test_invalid_wire_values_are_rejected_before_executing(self):
        for value in (
            ["abcd"],
            {"bytes_hex": "a"},
            {"bytes_hex": "AB"},
            {"bytes_hex": "ab\n "},
            {"bytes_hex": "ａｂ"},
            {"bytes_hex": 123},
            {"bytes_hex": "00", "path": "/dev/null"},
            {"url": "file:///dev/null"},
            {"bytes_hex": "00" * 2049},
        ):
            with self.subTest(value=repr(value)[:80]), self.assertRaises(ValueError):
                _local_worker._request(_frame(inputs={"value": value}, artifacts=True))
        duplicate = _frame(inputs={"value": {"bytes_hex": "ff"}}, artifacts=True).replace(
            b'"bytes_hex": "ff"', b'"bytes_hex": "ff", "bytes_hex": "ff"'
        )
        with self.assertRaises(ValueError):
            _local_worker._request(duplicate)

    def test_return_requires_opt_in_and_exact_bounded_bytes(self):
        def run_return(expression, **flags):
            return _run(_frame(source=_SOURCE.replace("return value", expression), **flags))

        self.assertEqual(run_return("return b'bytes'"), _FAILED)
        self.assertEqual(run_return("return b'bytes'", artifacts=False), _FAILED)
        for expression in (
            "return b'x' * 2049",
            "return bytearray(b'x')",
            "return memoryview(b'x')",
            "return type('Subclass', (bytes,), {})(b'x')",
            "return {'bytes_hex': '78'}",
        ):
            with self.subTest(expression=expression):
                self.assertEqual(run_return(expression, artifacts=True), _FAILED)

    def test_multi_request_requires_the_sorted_exact_asset_declaration(self):
        for changes in (
            {"artifacts": False}, {"artifacts": 1}, {"inputs": {"value": False}},
            {"materialization_assets": None}, {"materialization_assets": {}},
            {"materialization_assets": [_ASSETS[0]]},
            {"materialization_assets": _ASSETS[:2]},  # Declared four, asked for two.
            {"materialization_assets": [*_ASSETS, "ns:e"]},
            {"materialization_assets": _ASSETS[::-1]},
            {"materialization_assets": [_ASSETS[0]] * 4},
            {"materialization_assets": [*_ASSETS[:3], "invalid"]},
            {"materialization_assets": [*_ASSETS[:3], None]},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                _local_worker._request(_multi_frame("return None", **changes))
        duplicate = _multi_frame("return None")
        with self.assertRaises(ValueError):
            _local_worker._request(b'{"materialization_assets":null,' + duplicate[1:])

    def test_multi_request_accepts_one_exact_scalar_binding(self):
        for count in (2, 3, 4):
            assets = _ASSETS[:count]
            for seed in (None, False, True, 0, -(2**63), 2**63 - 1):
                body = f"return dict.fromkeys({assets!r}, repr(seed).encode())"
                with self.subTest(count=count, seed=seed):
                    reply = _run(_multi_frame(body, assets, parameters=("seed",), inputs={"seed": seed}))
                    self.assertEqual(reply, {
                        "version": 1, "status": "succeeded",
                        "outputs": {key: {"bytes_hex": repr(seed).encode().hex()} for key in assets},
                    })

    def test_multi_request_accepts_empty_and_binary_bytes_for_each_batch_size(self):
        for count in (2, 3, 4):
            assets = _ASSETS[:count]
            for data in (b"", b"\x00\xff\x80\n"):
                body = f"return {{key: seed[i::len({assets!r})] for i, key in enumerate({assets!r})}}"
                with self.subTest(count=count, data=data):
                    reply = _run(_multi_frame(
                        body, assets, parameters=("seed",), inputs={"seed": {"bytes_hex": data.hex()}},
                    ))
                    self.assertEqual(reply, {
                        "version": 1, "status": "succeeded",
                        "outputs": {key: {"bytes_hex": data[i::count].hex()} for i, key in enumerate(assets)},
                    })

    def test_multi_request_accepts_two_exact_scalar_bindings_in_a_two_root_graph(self):
        for count, first, second, after in (
            (2, False, None, None),
            (3, True, 0, ["produce"]),
            (4, -(2**63), 2**63 - 1, ["second", "produce", "gate"]),
        ):
            assets = _ASSETS[:count]
            encoded = repr((first, second)).encode().hex()
            with self.subTest(count=count, first=first, second=second):
                frame = _two_input_frame(
                    f"return dict.fromkeys({assets!r}, repr((seed, other)).encode())",
                    first, second, assets=assets, after=after,
                )
                result = _run_subprocess(json.dumps(frame).encode())
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stderr, b"")
                self.assertEqual(json.loads(result.stdout), {
                    "version": 1, "status": "succeeded",
                    "outputs": {key: {"bytes_hex": encoded} for key in assets},
                })

    def test_multi_request_rejects_non_scalar_or_inexact_two_input_bindings(self):
        frame = _two_input_frame("return None")
        for inputs in (
            {"seed": False}, {"other": None, "wrong": False},
            {"seed": False, "other": None, "extra": 0},
            *({"seed": invalid, "other": None} for invalid in (2**63, 0.0, [], {}, {"bytes_hex": ""})),
            {"seed": False, "other": {"bytes_hex": "00"}},
        ):
            with self.subTest(inputs=inputs), self.assertRaises(ValueError):
                _local_worker._request(json.dumps({**frame, "inputs": inputs}).encode())
        duplicate = json.dumps(frame).replace('"seed": false', '"seed": true, "seed": false')
        with self.assertRaises(ValueError):
            _local_worker._request(duplicate.encode())

    def test_multi_request_rejects_two_scalar_bindings_outside_the_exact_graph(self):
        frame = _two_input_frame("import os; os._exit(39)", after=["produce"])
        source = frame["source"]
        for invalid in (
            source.replace("'other': 'second'", "'other': 'gate'"),
            source.replace("@task(inputs=", "@task(after=['gate'], inputs="),
            source.replace("@task\ndef second", "@task(after=['gate'])\ndef second"),
            source.replace("@task\ndef second():", "@task(inputs={'x': 'gate'})\ndef second(x):"),
            source.replace("@task\ndef second", "@task(assets=['other:key'])\ndef second"),
            source.replace("@task\ndef second", "@task(retry={'delay_ms': 1})\ndef second"),
            source.replace("@task(after=['produce'])", "@task(after=['gate'])"),
            source.replace("@task(after=['produce'])", "@task(after=['produce'], retry={'delay_ms': 1})"),
            source + "\n@task(after=['produce'])\ndef extra():\n    return None\n",
        ):
            with self.subTest(source=invalid):
                result = _run_subprocess(json.dumps({**frame, "source": invalid}).encode())
                self.assertEqual((result.returncode, result.stdout, result.stderr), (2, b"", b""))

    def test_multi_request_rejects_missing_extra_or_invalid_bindings(self):
        for inputs in (
            {}, {"other": None}, {"seed": False, "extra": None},
            *({"seed": value} for value in (
                {"bytes_hex": "Ff"}, {"bytes_hex": "a"}, {"bytes_hex": "00", "extra": None},
                {"bytes_hex": "00" * 2049}, [], "0", 0.0, -(2**63) - 1, 2**63,
            )),
        ):
            with self.subTest(inputs=inputs), self.assertRaises(ValueError):
                _local_worker._request(_multi_frame("return None", parameters=("seed",), inputs=inputs))
        with self.assertRaises(ValueError):
            _local_worker._request(_multi_frame(
                "return None", parameters=("seed", "extra"),
                inputs={"seed": {"bytes_hex": "00"}, "extra": {"bytes_hex": "ff"}},
            ))

    def test_multi_request_rejects_producer_retry_and_mixed_edges(self):
        for parameters, inputs, option in (
            ((), {}, "retry={'delay_ms': 1, 'backoff': 'exponential'}"),
            ((), {}, "retry={'delay_ms': 1, 'max_retries': 2}"),
            (("seed",), {"seed": None}, "retry={'delay_ms': 1}"),
            (("seed",), {"seed": None}, "after=['gate']"),
        ):
            frame = _multi_frame("return None", parameters=parameters, inputs=inputs)
            frame = frame.replace(b"assets=[", option.encode() + b", assets=[", 1)
            with self.subTest(option=option, inputs=inputs), self.assertRaises(ValueError):
                _local_worker._request(frame)

    def test_standalone_multi_request_accepts_the_one_fixed_staging_retry(self):
        # The runner, not the child, classifies a CAS staging error; a
        # RetryTask from the producer is never retryable for materialization.
        frame = _multi_frame("return None").replace(
            b"assets=[", b"retry={'delay_ms': 1}, assets=[", 1
        )
        request = _local_worker._request(frame)
        self.assertEqual(request[3], True)
        self.assertEqual(request[5], _ASSETS)

    def test_multi_accepts_exact_bytes_dict_at_each_supported_arity(self):
        for count in (2, 3, 4):
            assets = _ASSETS[:count]
            data = {key: b"" for key in reversed(assets)}
            data[assets[-1]] = b"\x00\xff" * 1024
            with self.subTest(assets=assets):
                reply = _run(_multi_frame(f"return {data!r}", assets=assets))
                self.assertEqual(reply, {
                    "version": 1, "status": "succeeded",
                    "outputs": {key: {"bytes_hex": data[key].hex()} for key in assets},
                })

    def test_multi_rejects_wrong_shape_type_key_set_and_oversize_without_outputs(self):
        for expression in (
            "None", "False", "b'x'", "{}", "{'ns:a': b'x'}",
            "type('Mapping', (dict,), {})({'ns:a': b'x', 'ns:b': b'y'})",
            "{'ns:a': b'x', 'ns:b': b'y', 'ns:c': b'z'}",
            "{'ns:a': b'x', 'ns:other': b'y'}",
            "{type('Key', (str,), {})('ns:a'): b'x', 'ns:b': b'y'}",
            "{'ns:a': b'x', 'ns:b': bytearray(b'y')}",
            "{'ns:a': b'x', 'ns:b': type('Payload', (bytes,), {})(b'y')}",
            "{'ns:a': b'x' * 1024, 'ns:b': b'y' * 1025}",
        ):
            with self.subTest(expression=expression):
                for parameters, inputs in (
                    ((), {}), (("seed",), {"seed": False}), (("seed",), {"seed": {"bytes_hex": "00"}}),
                ):
                    self.assertEqual(_run(_multi_frame(
                        f"return {expression}", assets=_ASSETS[:2], parameters=parameters, inputs=inputs,
                    )), _FAILED)

    def test_multi_mode_is_opt_in_even_when_artifacts_and_assets_are_declared(self):
        for expression, expected in (
            ("False", {"version": 1, "status": "succeeded", "value": False}),
            ("b'x'", {"version": 1, "status": "succeeded", "value": {"bytes_hex": "78"}}),
            ("{'ns:a': b'x', 'ns:b': b'y'}", _FAILED),
        ):
            frame = json.loads(_multi_frame(f"return {expression}", assets=_ASSETS[:2]))
            del frame["materialization_assets"]
            with self.subTest(expression=expression):
                self.assertEqual(_run(json.dumps(frame).encode()), expected)

    def test_two_input_batch_restrictions_do_not_change_ordinary_input_handling(self):
        frame = _two_input_frame("return seed + other", {"bytes_hex": "00"}, {"bytes_hex": "ff"})
        del frame["materialization_assets"]
        # The ordinary artifact worker may still read two bytes inputs, even aliases.
        frame["source"] = frame["source"].replace("'other': 'second'", "'other': 'gate'")
        self.assertEqual(_run(json.dumps(frame).encode()), {
            "version": 1, "status": "succeeded", "value": {"bytes_hex": "00ff"},
        })

    def test_multi_subprocess_replies_once_and_task_exception_has_no_outputs(self):
        for body, expected in (
            ("print('task output'); return {'ns:b': b'Y', 'ns:a': repr(seed).encode()}", {
                "version": 1, "status": "succeeded",
                "outputs": {"ns:a": {"bytes_hex": b"False".hex()}, "ns:b": {"bytes_hex": "59"}},
            }),
            ("raise RuntimeError('private task detail')", _FAILED),
        ):
            with self.subTest(body=body):
                result = _run_subprocess(_multi_frame(
                    body, assets=_ASSETS[:2], parameters=("seed",), inputs={"seed": False},
                ))
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stderr, b"")
                self.assertEqual(json.loads(result.stdout), expected)

    def test_bytes_subprocess_enforces_independent_input_and_aggregate_output_limits(self):
        first = b"\x00\xff" * 512
        second = b"\x80\n" * 512
        exact = "return {'ns:a': seed[:1024], 'ns:b': seed[1024:], 'ns:c': b'', 'ns:d': b''}"
        oversized_output = exact.replace("'ns:d': b''", "'ns:d': b'x'")
        for body, data, status, reply in (
            (exact, first + second, 0, {"version": 1, "status": "succeeded", "outputs": {
                "ns:a": {"bytes_hex": first.hex()}, "ns:b": {"bytes_hex": second.hex()},
                "ns:c": {"bytes_hex": ""}, "ns:d": {"bytes_hex": ""},
            }}),
            (oversized_output, first + second, 0, _FAILED),
            ("import os; os._exit(39)", first + second + b"x", 2, None),
            ("from flow_sdk.local import RetryTask; raise RetryTask()", first + second, 0, _FAILED),
        ):
            with self.subTest(body=body, input_size=len(data)):
                result = _run_subprocess(_multi_frame(
                    body, parameters=("seed",), inputs={"seed": {"bytes_hex": data.hex()}},
                ))
                self.assertEqual(result.returncode, status)
                self.assertEqual(result.stderr, b"")
                if reply is None:
                    self.assertEqual(result.stdout, b"")
                else:
                    self.assertEqual(json.loads(result.stdout), reply)


class MappedSlotTests(unittest.TestCase):
    @staticmethod
    def _slots(days, civil="daily:total", whole="summary:total"):
        slots = {f"civil-day:{1730419200 + day * 86400}": civil for day in range(days)}
        return slots | {"whole-asset": whole}

    def test_two_or_more_days_of_one_asset_and_a_distinct_whole_asset(self):
        for days in (2, 5, 31):
            slots = self._slots(days)
            self.assertEqual(_local_worker._mapped_slots(slots), slots)

    def test_invalid_day_counts_assets_and_keys_are_refused(self):
        mixed = self._slots(4)
        mixed["civil-day:1730678400"] = "other:total"  # a later day, not the second
        invalid = [
            self._slots(1),
            self._slots(32),
            mixed,
            self._slots(3, whole="daily:total"),
            {k: v for k, v in self._slots(3).items() if k != "whole-asset"},
            self._slots(2) | {"civil-day:01730419200": "daily:total"},
            self._slots(2) | {"hour:1730419200": "daily:total"},
        ]
        for slots in invalid:
            with self.assertRaises(ValueError):
                _local_worker._mapped_slots(slots)


if __name__ == "__main__":
    unittest.main()
