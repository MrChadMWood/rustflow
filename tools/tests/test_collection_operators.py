"""Ordinary collection computation over native families; not task qualification."""
import json
import os
import unittest
from pathlib import Path

from test_declared_expansion import DeclaredExpansion
from store_fixtures import database


class OperatorJourney(DeclaredExpansion):
    def test_presence_filter_keeps_present_null_and_drops_only_absent_slots(self):
        def transform(source):
            source = source.replace('DAG, task, TaskContext', 'DAG, task, TaskContext, ABSENT')
            source = source.replace('@task\ndef work', '@task(optional=True)\ndef work')
            source = source.replace('return chunk\n', 'return None if chunk == "one" else ABSENT\n')
            source = source.replace(
                "result = [slot['value'] for slot in values]\n    assert result == ['one', 'two']\n    return result",
                "assert values == [{'key':'z','presence':'PRESENT','value':None},{'key':'a','presence':'ABSENT'}]\n"
                "    result = [slot['value'] for slot in values if slot['presence'] == 'PRESENT']\n"
                "    assert result == [None]\n    return result",
            )
            return source
        self.construct_declared(transform=transform)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(
            outcome['tasks']['gather']['outputs']['result']['result']['payload']['value'],
            {'tag': 'list', 'items': [{'tag': 'null'}]},
        )
        self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\nwork:two\ngather\n')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.passed = True

    def test_filter_to_empty_is_successful_data_not_native_skip(self):
        def transform(source):
            source = source.replace('return result\nwith DAG',
                "return [value for value in result if value == 'not-selected']\n"
                "@task\ndef consume(value):\n    mark('consume')\n"
                "    assert value == []\n    return 'filtered-empty'\nwith DAG",
            )
            return source.replace('gather(template.collect())', 'consume(gather(template.collect()))')
        self.construct_declared(transform=transform)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'SUCCEEDED')
        self.assertEqual(outcome['tasks']['gather']['execution'], 'SUCCEEDED')
        self.assertEqual(
            outcome['tasks']['gather']['outputs']['result']['result']['payload']['value'],
            {'tag': 'list', 'items': []},
        )
        self.assertEqual(
            outcome['tasks']['consume']['outputs']['result']['result']['payload']['value'],
            {'tag': 'text', 'value': 'filtered-empty'},
        )
        self.assertEqual(outcome['blocked_tasks'], [])
        self.assertEqual(self.task_marker.read_text(), 'rows\nwork:one\nwork:two\ngather\nconsume\n')
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        self.passed = True

    def test_two_native_families_feed_ordinary_filter_zip_product_reduce_and_data(self):
        self.check_operator_journey([3, 1], [10, 20])

    def test_observed_empty_families_preserve_empty_operators_and_reduce_seed(self):
        self.check_operator_journey([], [])

    def test_explicit_strict_zip_length_failure_blocks_downstream_without_native_skip(self):
        self.check_operator_journey([3, 1], [10], strict_zip_failure=True)

    def check_operator_journey(self, left_values, right_values, strict_zip_failure=False):
        self.enable_declared()
        source = '''from pathlib import Path
from flow_sdk import DAG, task, TaskContext
def mark(text):
    with Path(TASK_MARKER).open('a') as stream:
        stream.write(text+'\\n')
@task(codec='file', max_bytes=4096)
def rows(values, *, context: TaskContext):
    import json
    mark('rows:'+str(values))
    output = context.output_file()
    with output.open() as stream:
        for index, number in enumerate(values):
            key = ('z','a')[index]
            stream.write((json.dumps({'key':key,'inputs':{'number':{'tag':'int','decimal':str(number)}}})+'\\n').encode())
    return output
@task
def mapped(number):
    assert number is not None, 'original template must never execute'
    mark('mapped:'+str(number))
    return number*2
@task
def operators(left, right):
    from functools import reduce
    from itertools import product
    mark('operators')
    left = [item['value'] for item in left]
    right = [item['value'] for item in right]
    assert left == EXPECTED_LEFT and right == EXPECTED_RIGHT
    assert list(filter(lambda value: value>3,left)) == EXPECTED_FILTER
    assert list(zip(left,right,strict=True)) == EXPECTED_ZIP
    assert list(product(left,right)) == EXPECTED_PRODUCT
    return reduce(lambda total,value: total+value,left+right,0)
@task
def consume(value):
    mark('consume')
    assert value == EXPECTED_SUM
    return value+1
with DAG('operators') as workflow:
    left = rows(values=LEFT_VALUES)
    right = rows(values=RIGHT_VALUES)
    mapped_left = mapped(number=None)
    mapped_right = mapped(number=None)
    workflow.keyed_map(mapped_left,left,input_names=['number'])
    workflow.keyed_map(mapped_right,right,input_names=['number'])
    consume(operators(mapped_left.collect(),mapped_right.collect()))
'''
        left = [value * 2 for value in left_values]
        right = [value * 2 for value in right_values]
        expected_sum = sum(left + right)
        replacements = dict(
            LEFT_VALUES=left_values,
            RIGHT_VALUES=right_values,
            EXPECTED_LEFT=left,
            EXPECTED_RIGHT=right,
            EXPECTED_FILTER=[value for value in left if value > 3],
            EXPECTED_ZIP=list(zip(left, right)),
            EXPECTED_PRODUCT=[(a, b) for a in left for b in right],
            EXPECTED_SUM=expected_sum,
        )
        for name, value in replacements.items():
            source = source.replace(name, repr(value))
        self.construct(source=source)
        result = self.run_workflow()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        outcome = json.loads(result.stdout)
        self.assertEqual(outcome['execution'], 'FAILED' if strict_zip_failure else 'SUCCEEDED')
        if strict_zip_failure:
            self.assertEqual(outcome['tasks']['operators']['execution'], 'FAILED')
            self.assertEqual(outcome['blocked_tasks'], ['consume'])
            self.assertNotIn('consume', outcome['tasks'])
            self.assertNotIn('consume', self.task_marker.read_text().splitlines())
            self.assertEqual(outcome.get('canceled_tasks', {}), {})
        else:
            self.assertEqual(
                outcome['tasks']['consume']['outputs']['result']['result']['payload']['value'],
                {'tag': 'int', 'decimal': str(expected_sum + 1)},
            )
        with database(self.workspace / 'metadata.sqlite') as connection:
            for kind, count in [
                ('KEYED_DISCOVERY_PUBLISHED', 2),
                ('WORKFLOW_KEYED_EXPANSION_SEALED', 1),
                ('WORKFLOW_EXPANSION_CHILD_ALLOCATED', len(left) + len(right)),
            ]:
                self.assertEqual(
                    connection.execute('SELECT count(*) FROM facts WHERE kind=?', (kind,)).fetchone()[0],
                    count,
                )
            before = connection.execute('SELECT * FROM task_completions ORDER BY rowid').fetchall()
        marker = self.task_marker.read_text()
        self.assertEqual(len(marker.splitlines()), (3 if strict_zip_failure else 4) + len(left) + len(right))
        self.assertFalse(self.source.exists())
        inspected = self.run_workflow('inspect', interpreter='/nonexistent')
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout), outcome)
        replay = self.run_workflow()
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout), outcome)
        with database(self.workspace / 'metadata.sqlite') as connection:
            self.assertEqual(connection.execute('SELECT * FROM task_completions ORDER BY rowid').fetchall(), before)
        self.assertEqual(self.task_marker.read_text(), marker)
        self.passed = True


def load_tests(loader, tests, pattern):
    # Explicit test-profile configuration, not an efficiency claim or a change
    # to either retained profile. Original 100k NONPASS evidence stays separate.
    selected = os.environ.get('RUSTFLOW_OPERATOR_PROFILE')
    if selected is not None:
        import test_trusted_builder
        import test_python_workflow
        profile = Path(selected).resolve(strict=True)
        test_trusted_builder.PROFILE = profile
        test_python_workflow.PROFILE = profile
    return unittest.TestSuite(
        OperatorJourney(name) for name in sorted(OperatorJourney.__dict__)
        if name.startswith('test_')
    )
