"""Keyboard drill-down for an accepted output with a real named-input proof."""
import hashlib
import json
import os
from pathlib import Path
import sys
import subprocess
import tempfile

from playwright.sync_api import expect, sync_playwright

from publication_navigation import Fixture, coordinate_id, native, write
from workflow_navigation import HOLD_BODY


ENTRY = '''from flow_sdk import DAG, Output, task
from helper import reading

@task(outputs={'data': Output(), 'decoy': Output()})
def producer():
    return {'data': reading(), 'decoy': reading()}

@task(output_name='total')
def consumer(selected):
    return selected + 1

with DAG('lineage') as workflow:
    ports = producer()
    consumer(ports['data'])
'''

# Hold delivery of an already decoded, genuine response; do not substitute a
# response body or change the request. One turn after release checks retirement.
HOLD = '''(() => {
    const gate = window.lineageGate = {armed: false, signal: null, release: null, drained: false};
    const fetchNative = window.fetch;
    window.fetch = function(path, options) {
        if (gate.armed && path === '/query' && JSON.parse(options.body).query === 'materialization-dependencies') {
            gate.signal = options.signal;
        }
        return fetchNative.apply(this, arguments);
    };
    const decode = Response.prototype.json;
    Response.prototype.json = async function() {
        const data = await decode.call(this);
        if (gate.armed && data.scope === 'DIRECT_OBSERVED_DATA_INPUTS') {
            gate.armed = false;
            await new Promise(resolve => {
                gate.release = () => {
                    resolve();
                    setTimeout(() => { gate.drained = true; }, 0);
                };
            });
        }
        return data;
    };
})();'''


class LineageFixture(Fixture):
    def prepare(self):
        self.call('init', mutate=True)
        entry = self.directory / 'entry.py'
        bundle = self.directory / 'prepared.rfpy'
        entry.write_text(ENTRY)
        helper = self.directory / 'helper.py'
        helper.write_text('def reading():\n    return 7\n')
        args = [str(native.PYTHON), '-I', '-S', '-c',
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));"
                "runpy.run_module('flow_sdk.prepare',run_name='__main__')",
                str(native.ROOT / 'python'), '--entry', str(entry), '--module', 'helper', str(helper), '--out', str(bundle)]
        prepared = subprocess.run(args, capture_output=True, text=True, timeout=20)
        write(self.directory / 'prepare.json', {'args': args, 'exit': prepared.returncode,
              'stdout': prepared.stdout, 'stderr': prepared.stderr})
        assert prepared.returncode == 0, prepared.stderr
        for path in (entry, helper):
            path.rename(path.with_suffix('.disabled'))
        run = self.call('run', bundle, '--interpreter', native.PYTHON,
                        '--trust-project', '--prepared-project', mutate=True)
        source = f'command:r128:{self.counter:032x}'
        bundle.rename(bundle.with_suffix('.disabled'))
        assert not any(path.exists() for path in (entry, helper, bundle))
        tasks = run['workflow']['tasks']
        results = {task: {port: output['result'] for port, output in receipt['outputs'].items()}
                   for task, receipt in tasks.items()}
        assert results['producer']['data']['record_id'] == results['producer']['decoy']['record_id']
        assert results['consumer']['total']['payload']['value'] == {'tag': 'int', 'decimal': '8'}
        scope = {'name': ['production'], 'account_scope': 'local', 'resource_scope': 'demo'}
        policy = {'kind': 'NATIVE_PUBLICATION_POLICY_V2', 'revision': '1',
                  'mode': 'NATIVE_JSON_RESULTS_V1', 'members': [], 'requirements': [], 'release_groups': []}
        materials = {}
        # Publish the consumer and the unconsumed decoy, not the consumed port.
        for task, port in (('consumer', 'total'), ('producer', 'decoy')):
            record = self.call('asset', 'capture', mutate=True, request={
                'source_command_id': source, 'task_path': task, 'output_name': port,
                'key': {'namespace': 'demo', 'path': [task]}, 'scope': scope,
                'producer_name': 'main', 'metadata': {'tag': 'map', 'entries': {}},
            })['record']
            material = record['payload']
            assert material['result_id'] == results[task][port]['record_id']
            coord = {'asset_key_id': material['asset_key_id'], 'scope': scope, 'partition': None}
            materials[record['record_id']] = (task, port)
            policy['members'].append({'coordinate': coord,
                'producer_rule': {'mode': 'AUTHORIZED_NATIVE_SOURCE_RUNS'}})
        policy['members'].sort(key=lambda member: coordinate_id(member['coordinate']))
        head = self.call('asset', 'published', '--limit', '1')['head_acceptance']
        activation = self.activate(head, policy)
        candidate = self.call('asset', 'prepare-publication', mutate=True, request={
            'expected_parent': activation['event_id'], 'removals': [], 'materializations': sorted(materials),
        })
        accepted = self.call('asset', 'accept', candidate['candidate_id'], mutate=True)
        first = self.call('asset', 'published', '--limit', '1')
        second = self.call('asset', 'published', '--limit', '1', '--head',
                           first['head_acceptance'], '--after', first['next_after'])
        assert first['head_acceptance'] == second['head_acceptance'] == accepted['event_id']
        assert not first['complete'] and second['complete']
        dependencies = {}
        for page in (first, second):
            row, = page['bindings']
            mid = row['materialization_id']
            task, port = materials[mid]
            deps = self.call('asset', 'dependencies', mid)
            assert deps['materialization_id'] == mid and deps['result_id'] == row['result_id']
            assert deps['producer_command_id'] == tasks[task]['command_id']
            assert (deps['task_path'], deps['output_name']) == (task, port)
            dependencies[mid] = deps
            if task == 'producer':
                assert deps['inputs'] == {}
                continue
            assert set(deps['inputs']) == {'selected'}
            proof = deps['inputs']['selected']['proof']
            producer = tasks['producer']
            assert proof == {'producer_command_id': producer['command_id'],
                             'producer_task_path': 'producer', 'producer_output_name': 'data',
                             'result_id': results['producer']['data']['record_id'],
                             'producer_run_id': producer['run_id'], 'producer_attempt_id': producer['attempt_id'],
                             'producer_completion_sequence': producer['committed_sequence'],
                             'producer_output_sequence': producer['outputs']['data']['committed_sequence']}
        write(self.directory / 'oracle.json', {'pages': [first, second], 'tasks': tasks,
                                               'dependencies': dependencies, 'policy': policy})
        return first, second, dependencies, policy


def journey(fixture, first, second, dependencies, policy):
    directory, workspace = fixture.directory, fixture.workspace
    files, tables = native.state(workspace), native.oracle(workspace)
    write(directory / 'before.json', {'files': files, 'tables': tables})
    traffic, steps, scalar_navigation = [], [], []
    with sync_playwright() as playwright, native.server(directory, workspace, 30000) as (port, token):
        origin = f'http://127.0.0.1:{port}'
        browser = playwright.chromium.launch(executable_path=os.environ['PLAYWRIGHT_CHROMIUM_EXECUTABLE'],
            headless=True, args=['--disable-background-networking', '--disable-component-update', '--no-first-run'])
        context = browser.new_context(forced_colors='active', service_workers='block')
        context.add_init_script(HOLD)
        context.add_init_script(HOLD_BODY)
        blocked = []

        def local_only(route):
            if route.request.url.startswith(origin + '/'):
                route.continue_()
            else:
                blocked.append('non-fixture request')
                route.abort()

        context.route('**/*', local_only)
        page = context.new_page()
        page.on('request', lambda req: traffic.append(req.post_data_json) if req.method == 'POST' else None)
        assets = {'/': 'index.html', '/app.js': 'app.js', '/app.css': 'app.css'}
        served = {}
        page.on('response', lambda response: served.update({response.url.removeprefix(origin): response})
                if response.url.removeprefix(origin) in assets else None)
        page.goto(origin)
        asset_hashes = {}
        for path, name in assets.items():
            body = served[path].body()
            assert body == (native.ROOT / 'web/assets' / name).read_bytes()
            asset_hashes[path] = hashlib.sha256(body).hexdigest()
        key = page.keyboard

        def seek(selector, direction='Tab'):
            for _ in range(40):
                if page.locator(selector).evaluate('node => node === document.activeElement'):
                    return
                key.press(direction)
            raise AssertionError(f'Unable to reach {selector} via {direction}')

        def read(selector, body, expected, direction='Tab'):
            seek(selector, direction)
            before = len(traffic)
            with page.expect_response(lambda response: response.url == origin + '/query') as pending:
                key.press('Enter')
            response = pending.value
            assert response.status == 200 and response.json() == expected
            size = len(response.body())
            assert 0 < size <= int(fixture.profile['query_bytes'])
            assert traffic[before:] == [body]
            steps.append({'request': body, 'response': expected, 'bytes': size})

        def select(selector, expected, after=None, head=None, direction='Tab'):
            read(selector, {'query': 'publication-page', 'limit': 1, 'after': after, 'head': head},
                 expected, direction)
            expect(page.locator('#publication-title')).to_be_focused()
            expect(page.locator('#publication-info')).to_contain_text('One accepted binding')
            expect(page.locator('#publication-lineage')).to_be_hidden()
            return expected['bindings'][0]['materialization_id']

        def drill(mid, hold=False):
            if hold:
                page.evaluate('Object.assign(lineageGate, {armed: true, drained: false, release: null})')
            data = dependencies[mid]
            read('#publication-inputs', {'query': 'materialization-dependencies', 'id': mid}, data)
            expect(page.locator('#lineage-title')).to_be_focused()
            if hold:
                page.wait_for_function('() => lineageGate.release !== null && !lineageGate.signal.aborted')
                expect(page.locator('#lineage-info')).to_contain_text('Reading direct inputs')
                return
            message = '1 named direct consumed data input.' if data['inputs'] else 'No direct consumed data inputs.'
            expect(page.locator('#lineage-info')).to_contain_text(message)
            expect(page.locator('#lineage-fields')).to_be_visible()
            shown = {field: data[field] for field in ('materialization_id', 'result_id', 'producer_command_id',
                                                       'task_path', 'output_name', 'partition')}
            shown.update(dependency_read_cut=data['read_cut'], named_inputs=data['inputs'])
            assert json.loads(page.locator('#lineage-fields').text_content()) == shown
            seek('#return-publication')
            key.press('Enter')
            expect(page.locator('#publication-inputs')).to_be_focused()
            expect(page.locator('#publication-lineage')).to_be_hidden()

        def drained():
            assert page.evaluate('lineageGate.signal.aborted')
            page.evaluate('lineageGate.release()')
            page.wait_for_function('() => lineageGate.drained')
            expect(page.locator('#publication-lineage')).to_be_hidden()
            expect(page.locator('#lineage-fields')).to_have_text('')

        seek('#capability')
        key.insert_text(token)
        key.press('Tab')
        key.press('Enter')
        expect(page.locator('#status')).to_contain_text('AUTHENTICATED')
        assert traffic == [{}]
        mid = select('#publication-first', first)
        for outcome in ('success', 'error'):
            for successor in ('open-lineage', 'return-publication'):
                if successor == 'return-publication':
                    read('#publication-inputs', {'query': 'materialization-dependencies', 'id': mid}, dependencies[mid])
                    expect(page.locator('#lineage-fields')).to_be_visible()
                page.locator('#query').select_option('summary' if outcome == 'success' else 'task')
                if outcome == 'error':
                    page.locator('#entity').fill('invalid-task-id')
                page.evaluate("Object.assign(bodyGate, {method: 'json', release: null})")
                request = {'query': 'summary'} if outcome == 'success' else {'query': 'task', 'id': 'invalid-task-id'}
                with page.expect_response(lambda response: response.url == origin + '/query') as pending:
                    page.locator('#inspect button').press('Enter')
                response = pending.value
                body = response.json()
                if outcome == 'success':
                    assert body['data']['workspace_id']
                else:
                    assert body == {'error': 'INVALID_QUERY'}
                steps.append({'request': request, 'response': body, 'bytes': len(response.body())})
                page.wait_for_function('bodyGate.release !== null')
                if successor == 'open-lineage':
                    read('#publication-inputs', {'query': 'materialization-dependencies', 'id': mid}, dependencies[mid])
                    expect(page.locator('#lineage-fields')).to_be_visible()
                    focus = '#lineage-title'
                else:
                    page.locator('#return-publication').press('Enter')
                    expect(page.locator('#publication-lineage')).to_be_hidden()
                    focus = '#publication-inputs'
                expect(page.locator(focus)).to_be_focused()
                detail = page.locator('#detail').inner_text()
                status = page.locator('#status').inner_text()
                page.evaluate('bodyGate.release()')
                expect(page.locator('#inspect button')).to_be_enabled()
                expect(page.locator(focus)).to_be_focused()
                expect(page.locator('#detail')).to_have_text(detail)
                expect(page.locator('#status')).to_have_text(status)
                scalar_navigation.append({'held_scalar': outcome, 'successor': successor, 'result': 'PASS'})
                if successor == 'open-lineage':
                    page.locator('#return-publication').press('Enter')
        drill(mid)
        drill(mid, hold=True)
        mid = select('#publication-next', second, first['next_after'], first['head_acceptance'])
        drained()
        expect(page.locator('#publication-title')).to_be_focused()
        drill(mid)
        mid = select('#publication-first', first, direction='Shift+Tab')
        assert dependencies[mid]['task_path'] == 'consumer'
        native.assert_passive(files, native.state(workspace))
        assert native.oracle(workspace) == tables
        # Advance only the acceptance head. The visible row stays at its old
        # cut. Lineage must still use the row's immutable materialization ID.
        policy = {**policy, 'revision': '2'}
        successor = fixture.activate(first['head_acceptance'], policy)
        assert successor['event_id'] != first['head_acceptance']
        current = fixture.call('asset', 'published', '--limit', '1')
        assert current['head_acceptance'] == successor['event_id'] and current['bindings'] == first['bindings']
        latest = fixture.call('asset', 'dependencies', mid)
        assert int(latest['read_cut']) > int(dependencies[mid]['read_cut'])
        assert latest == {**dependencies[mid], 'read_cut': latest['read_cut']}
        dependencies[mid] = latest
        native_after_write = native.state(workspace), native.oracle(workspace)
        write(directory / 'successor.json', {'acceptance': successor, 'page': current, 'dependency': latest,
                                             'files': native_after_write[0], 'tables': native_after_write[1]})
        drill(mid)
        assert first['head_acceptance'] in page.locator('#publication-fields').inner_text()
        drill(mid, hold=True)
        seek('#forget', 'Shift+Tab')
        key.press('Enter')
        drained()
        expect(page.locator('#status')).to_have_text('Capability forgotten')
        expect(page.locator('#capability')).to_be_focused()
        expect(page.locator('#publication-inputs')).to_be_hidden()
        expect(page.locator('#publication-fields dd')).to_have_count(0)
        assert not blocked
        assert traffic == [{}] + [step['request'] for step in steps]
        browser.close()
    after = native.state(workspace)
    native.assert_passive(native_after_write[0], after)
    assert native.oracle(workspace) == native_after_write[1]
    write(directory / 'browser.json', {'assets': asset_hashes, 'steps': steps, 'traffic': traffic,
          'scalar_navigation': scalar_navigation,
          'retired_after': ['publication page change', 'Forget'], 'listener_stopped': True,
          'passive': True, 'forced_colors': True})
    write(directory / 'after.json', {'files': after, 'tables': native.oracle(workspace)})


if __name__ == '__main__':
    if len(sys.argv) == 3:
        phase, name = sys.argv[1:]
        fixture = LineageFixture(Path(name))
        if phase == 'prepare':
            fixture.prepare()
        elif phase == 'browser':
            oracle = json.loads((fixture.directory / 'oracle.json').read_bytes())
            fixture.counter = sum('--intent' in row['args'] for row in map(json.loads,
                                  (fixture.directory / 'commands.jsonl').read_text().splitlines()))
            journey(fixture, *oracle['pages'], oracle['dependencies'], oracle['policy'])
        else:
            raise ValueError(phase)
    else:
        directory = Path(tempfile.mkdtemp(prefix='lineage-', dir=os.environ['FLOW_PUBLICATION_FIXTURES']))
        print(f'Owned fixture: {directory}', flush=True)
        fixture = LineageFixture(directory)
        journey(fixture, *fixture.prepare())
    print('PASS: ' + ('prepared exact fixture' if sys.argv[1:2] == ['prepare'] else
          'exact named port proof, empty input set, keyboard return, and retired native responses'))
