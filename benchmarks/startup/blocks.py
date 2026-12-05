"""Fixed-seed, bounded primary startup blocks. Exploratory, never confirmation."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import time

try:
    from . import measure, warm_cache
except ImportError:  # Direct script entry point.
    import measure
    import warm_cache


RAW_CAP = 8 * 1024 * 1024  # Existing native evidence reader's raw-file limit.


def _json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('DUPLICATE_JSON_KEY')
            result[key] = value
        return result

    def constant(_):
        raise ValueError('INVALID_JSON_NUMBER')

    return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)


def plan(seed, *, warmup_blocks=0, measured_blocks=2):
    """Fix every slot before any filesystem observation or process launch."""
    if not isinstance(seed, str) or not re.fullmatch('[0-9a-f]{64}', seed):
        raise ValueError('INVALID_BLOCK_SEED')
    if (type(warmup_blocks) is not int or type(measured_blocks) is not int
            or warmup_blocks < 0 or measured_blocks < 1
            or warmup_blocks + measured_blocks > 32):
        raise ValueError('INVALID_BLOCK_COUNTS')
    slots = []
    for index in range(warmup_blocks + measured_blocks):
        order_bit = hashlib.sha256(
            b'rustflow-startup-block-order-v1\0' + bytes.fromhex(seed)
            + index.to_bytes(4, 'big')).digest()[0] & 1
        commands = ['--help', '--version']
        if order_bit:
            commands.reverse()
        slots.append({'phase': 'WARMUP' if index < warmup_blocks else 'MEASUREMENT',
                      'ordinal': index if index < warmup_blocks else index - warmup_blocks,
                      'commands': commands})
    return {'schema_version': 1, 'purpose': 'EXPLORATORY_PRIMARY_STARTUP_BLOCKS',
            'seed': seed, 'warmup_blocks': warmup_blocks, 'measured_blocks': measured_blocks,
            'order_algorithm': 'SHA256_DOMAIN_SEED_U32BE_LOW_BIT_V1', 'slots': slots}


class CacheObserver:
    """One preparation allowance, then non-warming snapshots on one run deadline."""

    def __init__(self, entries):
        warm_cache.validate_entries(entries)
        self.entries = [dict(entry) for entry in entries]
        self.preparation = None

    def before(self, deadline_ns):
        try:
            if self.preparation is None:
                remaining = (deadline_ns - time.perf_counter_ns()) / 1_000_000_000
                if remaining <= 0:
                    return {'status': 'FAILED', 'error': 'CACHE_PREPARATION_DEADLINE'}
                self.preparation = warm_cache.prepare(self.entries, timeout=min(10.0, remaining))
            if self.preparation['status'] == 'FAILED':
                return {'status': 'FAILED', 'error': 'CACHE_PREPARATION_FAILED'}
            return warm_cache.observe(self.preparation, deadline_ns=deadline_ns)
        except (OSError, ValueError) as error:
            return {'status': 'FAILED', 'error': str(error)}

    def after(self, deadline_ns):
        try:
            if self.preparation is None or self.preparation['status'] == 'FAILED':
                return {'status': 'FAILED', 'error': 'CACHE_PREPARATION_FAILED'}
            return warm_cache.observe(self.preparation, deadline_ns=deadline_ns)
        except (OSError, ValueError) as error:
            return {'status': 'FAILED', 'error': str(error)}


def _validate_primary(row):
    """Check complete command-specific terminal semantics, in addition to EOF/reap."""
    raw = bytes.fromhex(row['stdout_hex'])
    if row['operation'] == '--version':
        if not raw.endswith(b'\n') or not measure._valid_version(raw[:-1].decode('utf-8')):
            raise ValueError('INVALID_PRIMARY_VERSION')
    else:
        # These required public sections and the final complete sentence distinguish
        # help from version, a prefix-only response, and truncated help output.
        text = raw.decode('utf-8')
        if (not text.startswith('Rustflow development build\n')
                or not all(section in text for section in (
                    '\nflow init --workspace DIR', '\nflow run|compile SOURCE',
                    '\nflow help|version --json --startup-observation'))
                or not text.endswith((
                    'current health NOT_EVALUATED.\n',
                    'HTTP plan pages remain ordinary-workflow archives, not saved-plan inspection. '
                    'See docs/formats/bound-workflow-plans.md.\n',
                ))):
            raise ValueError('INVALID_PRIMARY_HELP')


def derive(report):
    """Derive block values solely from complete, ordered retained invocations.

    This is a deterministic interpreter, not authentication of a supplied report.
    Unknown or unattempted slots never acquire fabricated analysis measurements.
    """
    if (type(report.get('schema_version')) is not int or report['schema_version'] != 1
            or report.get('purpose') != 'EXPLORATORY_PRIMARY_STARTUP_BLOCKS'
            or report.get('performance_qualified') is not False
            or type(report.get('binary_binding_unchanged')) is not bool
            or type(report.get('runner_sources_unchanged')) is not bool):
        raise ValueError('NOT_EXPLORATORY_BLOCK_REPORT')
    declared = report['block_plan']
    expected = plan(declared['seed'], warmup_blocks=declared['warmup_blocks'],
                    measured_blocks=declared['measured_blocks'])
    if (declared != expected or type(declared['schema_version']) is not int
            or any(type(slot['ordinal']) is not int for slot in declared['slots'])):
        raise ValueError('CHANGED_BLOCK_PLAN')
    samples = report['samples']
    if len(samples) != 2 * len(expected['slots']):
        raise ValueError('INCOMPLETE_INVOCATION_LEDGER')
    blocks = []
    known = {'OBSERVED', 'OPERATION_FAILED', 'RESPONSE_INVALID', 'SAMPLE_DEADLINE',
             'OUTPUT_LIMIT', 'NOT_RUN', 'SHUTDOWN_UNRESOLVED', 'LAUNCH_FAILED',
             'OBSERVER_IO_FAILED'}
    for index, slot in enumerate(expected['slots']):
        rows = samples[2 * index:2 * index + 2]
        statuses = []
        for offset, row in enumerate(rows):
            if (type(row.get('sequence')) is not int or type(row.get('iteration')) is not int
                    or row['sequence'] != 2 * index + offset or row['iteration'] != index
                    or row.get('operation') != slot['commands'][offset]
                    or row.get('mode') != 'plain' or row.get('status') not in known):
                raise ValueError('INVALID_BLOCK_INVOCATION')
            status = row['status']
            if status == 'OBSERVED':
                if (type(row.get('exit_code')) is not int or row['exit_code'] != 0 or row.get('stderr_hex') != ''
                        or row.get('stdout_discarded_bytes') != 0
                        or row.get('stderr_discarded_bytes') != 0
                        or row.get('cleanup') != {'reaped': True, 'pidfd_dead': True, 'output_eof': True}
                        or row.get('argv') != [report['binary']['path'], row['operation']]
                        or type(row.get('launch_through_reap_ns')) is not int
                        or not 0 < row['launch_through_reap_ns'] < 2**64):
                    raise ValueError('INCOMPLETE_SUCCESSFUL_INVOCATION')
                _validate_primary(row)
            statuses.append(status)
        product_failure = any(status in ('OPERATION_FAILED', 'RESPONSE_INVALID') for status in statuses)
        # Product outcomes take precedence over accompanying observer/cache errors.
        outcome = ('FAILED' if product_failure else
                   'TIMED_OUT' if 'SAMPLE_DEADLINE' in statuses else
                   'RESOURCE_LIMIT' if 'OUTPUT_LIMIT' in statuses else
                   'NOT_RUN' if 'NOT_RUN' in statuses else
                   'HARNESS_INVALID' if any(status != 'OBSERVED' for status in statuses) else
                   'SUCCEEDED')
        cache_failed = any(row.get(key, {}).get('status') == 'FAILED'
                           for row in rows for key in ('cache_before', 'cache_after'))
        binding_lost = not report['binary_binding_unchanged'] or not report.get('runner_sources_unchanged', False)
        if outcome == 'SUCCEEDED' and (cache_failed or binding_lost):
            outcome = 'HARNESS_INVALID'
        reason = None
        if outcome == 'HARNESS_INVALID':
            identity_lost = binding_lost or any(
                file.get('error') == 'CACHE_FILE_IDENTITY_MISMATCH'
                for row in rows for key in ('cache_before', 'cache_after')
                for file in row.get(key, {}).get('files', []))
            reason = 'MACHINE_BINDING_LOST' if identity_lost else 'OBSERVER_FAULT'
        value = max(row['launch_through_reap_ns'] for row in rows) if outcome == 'SUCCEEDED' else None
        blocks.append({'phase': slot['phase'], 'ordinal': slot['ordinal'], 'outcome': outcome,
                       'invalidity_reason': reason,
                       'measurement': {'value': str(value)} if value is not None else None})
    return blocks


def run(binary, scratch_parent, *, seed, warmup_blocks=0, measured_blocks=2,
        cache_entries=None, sample_timeout_ms=2000, run_timeout_ms=30000,
        output_cap=16384, total_output_cap=65536, journal_dir=None):
    fixed = plan(seed, warmup_blocks=warmup_blocks, measured_blocks=measured_blocks)
    started = time.perf_counter_ns()
    observer = CacheObserver(cache_entries) if cache_entries is not None else None
    primary = [(index, command, 'plain') for index, slot in enumerate(fixed['slots'])
               for command in slot['commands']]
    source_paths = [Path(module.__file__).resolve() for module in (measure, warm_cache)] + [Path(__file__).resolve()]
    sources = [{'path': str(path), **measure._hash(path)} for path in source_paths]
    def record(row):
        if row['status'] == 'OBSERVED':
            try:
                _validate_primary(row)
            except (ValueError, UnicodeError) as error:
                row.update(status='RESPONSE_INVALID', response_error=str(error))
        if journal_dir is not None:
            _write(Path(journal_dir) / f'invocation-{row["sequence"]:03d}.json', row)
    report = measure._run(binary, scratch_parent, iterations=len(fixed['slots']),
                          sample_timeout_ms=sample_timeout_ms, run_timeout_ms=run_timeout_ms,
                          output_cap=output_cap, total_output_cap=total_output_cap,
                          primary_plan=primary, observer=observer, record_sample=record)
    report['block_plan'] = fixed
    report['purpose'] = fixed['purpose']
    report['profile']['warmups'] = warmup_blocks
    report['cache_preparation'] = observer.preparation if observer is not None else None
    report['cache_regime'] = 'SELECTED_FILE_SNAPSHOTS_NOT_WARM_QUALIFICATION' if observer else 'UNCONTROLLED'
    report['runner_sources'] = sources
    report['runner_sources_unchanged'] = all(
        measure._hash(path) == {key: entry[key] for key in ('sha256', 'size_bytes')}
        for path, entry in zip(source_paths, sources))
    if not report['runner_sources_unchanged']:
        report['behavior_checks_passed'] = False
    report['blocks'] = derive(report)
    report['behavior_checks_passed'] = report['behavior_checks_passed'] and all(
        block['outcome'] == 'SUCCEEDED' for block in report['blocks'])
    report['analysis_available'] = all(row['status'] != 'NOT_RUN' for row in report['samples'])
    report['performance_qualified'] = False
    report['inclusive_block_runner_wall_ns'] = time.perf_counter_ns() - started
    return report


def analysis_input(report_path, evidence_root):
    """Read and bind actual retained raw bytes; accept no caller-supplied quantities."""
    path = Path(report_path).resolve(strict=True)
    root = Path(evidence_root).resolve(strict=True)
    relative = path.relative_to(root)
    with path.open('rb') as stream:
        raw = stream.read(RAW_CAP + 1)
    if len(raw) > RAW_CAP:
        raise ValueError('RAW_REPORT_LIMIT')
    report = _json(raw)
    blocks = derive(report)
    if any(row['status'] == 'NOT_RUN' for row in report['samples']):
        raise ValueError('INCOMPLETE_BLOCKS_NO_ANALYSIS')
    fixed = report['block_plan']
    return {'schema_version': 1, 'purpose': 'PILOT', 'synthetic': False, 'metric': 'startup',
            'warmup_trials': fixed['warmup_blocks'], 'measured_trials': fixed['measured_blocks'],
            'quantity_scope': 'PARENT_LAUNCH_TO_REAP_WALL_NS',
            'assumptions': {'iid_stationary': False, 'paired_randomized': True,
                            'contracts_matched': False, 'process_tree_accounted': False},
            'raw_sources': [{'path': str(relative), 'sha256': hashlib.sha256(raw).hexdigest(),
                             'size_bytes': len(raw)}], 'samples': blocks}


def _write(path, value):
    raw = (json.dumps(value, indent=2, allow_nan=False) + '\n').encode()
    if len(raw) > RAW_CAP:
        raise ValueError('RAW_REPORT_LIMIT')
    with path.open('xb') as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def main():
    started = time.perf_counter_ns()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--scratch-parent', required=True)
    parser.add_argument('--seed', required=True)
    parser.add_argument('--warmup-blocks', type=int, default=0)
    parser.add_argument('--measured-blocks', type=int, default=2)
    parser.add_argument('--cache-entries', help='JSON list from a separately retained bound startup trace')
    parser.add_argument('--out', required=True, help='New owned output directory')
    args = parser.parse_args()
    fixed = plan(args.seed, warmup_blocks=args.warmup_blocks, measured_blocks=args.measured_blocks)
    entries = None
    if args.cache_entries:
        with Path(args.cache_entries).open('rb') as stream:
            raw = stream.read(65537)
        if len(raw) > 65536:
            raise ValueError('CACHE_DECLARATION_LIMIT')
        entries = _json(raw)
        warm_cache.validate_entries(entries)
    destination = Path(args.out).resolve()
    destination.mkdir()  # Refuse any pre-existing campaign, including failed evidence.
    _write(destination / 'plan.json', fixed)
    report = run(args.binary, args.scratch_parent, seed=args.seed,
                 warmup_blocks=args.warmup_blocks, measured_blocks=args.measured_blocks,
                 cache_entries=entries, journal_dir=destination)
    _write(destination / 'raw.json', report)
    if report['analysis_available']:
        _write(destination / 'analysis.json', analysis_input(destination / 'raw.json', destination))
    print(json.dumps({'out': str(destination), 'behavior_checks_passed': report['behavior_checks_passed'],
                      'analysis_available': report['analysis_available'], 'performance_qualified': False,
                      'inclusive_cli_through_analysis_fsync_ns': time.perf_counter_ns() - started}))
    return 0 if report['behavior_checks_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
