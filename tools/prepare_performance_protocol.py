#!/usr/bin/env python3
"""Create an unapproved B01 proposal alongside the immutable previous registration."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROTOCOLS = Path('benchmarks/protocols')
FIXTURES = Path('benchmarks/fixtures')
FIXTURE_COMMANDS = {
    'startup': 'startup-identity',
    'planning': 'planning-identity',
    'coordinator': 'coordinator-identity',
    'handoff': 'handoff-identity',
    'mapping': 'mapping-identity',
    'distribution_native': 'distribution-native-identity',
    'distribution_web': 'distribution-web-identity',
    'reuse_100_80': 'identity',
}


def encode(document):
    return (json.dumps(document, indent=2) + '\n').encode()


def reference(path, raw):
    return {'path': path.as_posix(), 'sha256': hashlib.sha256(raw).hexdigest(), 'size_bytes': len(raw)}


def read(root, path, cap=1024 * 1024):
    candidate = root / path
    if (path.is_absolute() or candidate != candidate.resolve(strict=True) or not candidate.is_relative_to(root)
            or not candidate.is_file() or candidate.stat().st_nlink != 1):
        raise ValueError(f'Expected a regular unlinked file within the source root: {path}')
    with candidate.open('rb') as stream:
        raw = stream.read(cap + 1)
    if len(raw) > cap:
        raise ValueError(f'Input exceeds limit: {path}')
    return raw


def native(root, binary, *args):
    result = subprocess.run([str(binary), *args], cwd=root, capture_output=True, text=True, timeout=30)
    if result.returncode:
        raise ValueError(f'Native {" ".join(args[:2])} refused: {result.stdout.strip() or result.stderr.strip()}')
    return json.loads(result.stdout)


def pilot_exclusions(root, previous, supplied):
    # Paths can change when pilots are exported. The prior exclusion digests and
    # byte lengths, not filenames or ambient directory listings, define the set.
    def key(row):
        return row['sha256'], row['size_bytes']

    required = {key(row) for row in previous}
    if len(required) != len(previous) or len(previous) > 32 or len(supplied) > 32:
        raise ValueError('Invalid pilot exclusion inventory')
    found = {}
    for path in supplied:
        raw = read(root, path, 8 * 1024 * 1024)
        row = reference(path, raw)
        if key(row) not in required or key(row) in found:
            raise ValueError(f'Unexpected, stale or duplicate pilot: {path}')
        found[key(row)] = row
    if required != found.keys():
        missing = ', '.join(row['sha256'] for row in previous if key(row) not in found)
        raise ValueError(f'Missing excluded pilot bytes (provide --pilot PATH): {missing}')
    return [found[key(row)] for row in previous]


def prepare(root, binary, revision, analysis, pilots):
    protocol_path = PROTOCOLS / f'performance-v{revision}.json'
    decision_path = PROTOCOLS / f'performance-v{revision}.draft-decision.json'
    if (root / protocol_path).exists() or (root / decision_path).exists():
        raise ValueError('Proposal revisions are immutable; select a new revision')

    # Carry forward the selected draft and its exclusions, with an exact byte
    # check on the predecessor. Never write the active pointer or old artifacts.
    decision = json.loads(read(root, Path('docs/decisions/B01.json')))
    predecessor = Path(decision['protocol']['path'])
    match = re.fullmatch(r'benchmarks/protocols/performance-v([0-9]+)\.json', predecessor.as_posix())
    if (decision['status'] != 'DRAFT_NOT_APPROVED' or decision['approval'] is not None
            or not match or revision <= int(match[1])):
        raise ValueError('Cannot supersede an approved, unknown or newer registration')
    previous = read(root, predecessor)
    if reference(predecessor, previous) != decision['protocol']:
        raise ValueError('Previous protocol binding changed')
    protocol = json.loads(previous)
    exclusions = pilot_exclusions(root, protocol['excluded_pilots'], pilots)
    direction = Path(decision['direction_source']['path'])
    if reference(direction, read(root, direction)) != decision['direction_source']:
        raise ValueError('Maintained directions changed; reconcile authority before drafting')

    if analysis.parent != PROTOCOLS:
        raise ValueError('Select a maintained analysis manifest under benchmarks/protocols')
    analysis_bytes = read(root, analysis)
    if json.loads(analysis_bytes) != native(root, binary, 'performance', 'analysis-identity'):
        raise ValueError('Analysis artifact differs from compiled native manifest')
    for workload in protocol['workloads']:
        metric = workload['metric']
        manifest = native(root, binary, 'performance-fixture', FIXTURE_COMMANDS[metric])
        path = Path(manifest['artifact_path'])
        if path.parent != FIXTURES or json.loads(read(root, path)) != manifest:
            raise ValueError(f'{metric} fixture differs from compiled native manifest: {path}')
        workload['fixture_identity'] = manifest['fixture_identity']

    protocol.update(protocol_id=f'B01-performance-direction-v{revision}',
                    author='RustFlow development proposal; not approved',
                    registered_at=datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                    reference_machine=None, target_profile=None, baseline=None, random_seed=None,
                    analysis=reference(analysis, analysis_bytes), excluded_pilots=exclusions)
    protocol_bytes = encode(protocol)
    # Native preflight verifies source bytes, authority identifiers and numeric
    # rules. Stage temporary bytes only; no named revision exists on refusal.
    with tempfile.TemporaryDirectory(prefix='.b01-preflight-', dir=root) as directory:
        stage = Path(directory)
        (stage / 'protocol.json').write_bytes(protocol_bytes)
        decision['protocol'] = reference((stage / 'protocol.json').relative_to(root), protocol_bytes)
        (stage / 'decision.json').write_bytes(encode(decision))
        report = native(root, binary, 'performance', 'check', '--decision', str(stage / 'decision.json'),
                        '--evidence-root', str(root), '--draft')
        if report.get('joins_valid') is not True or report.get('approval_state') != 'NOT_APPROVED':
            raise ValueError('Native preflight did not validate an unapproved draft')
    decision['protocol'] = reference(protocol_path, protocol_bytes)
    for path, raw in ((protocol_path, protocol_bytes), (decision_path, encode(decision))):
        with (root / path).open('xb') as stream:
            stream.write(raw)
    return {'decision': str(decision_path), 'protocol': str(protocol_path),
            'status': 'DRAFT_NOT_APPROVED', 'b01_closed': False, 'b02_closed': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true', required=True)
    parser.add_argument('--revision', type=int, required=True)
    parser.add_argument('--binary', type=Path, default=Path('target/debug/xtask'))
    parser.add_argument('--analysis-manifest', type=Path, default=PROTOCOLS / 'analysis-v9.json')
    parser.add_argument('--pilot', type=Path, action='append', default=[], metavar='PATH',
                        help='source-relative file with exact bytes of an excluded pilot (repeatable)')
    args = parser.parse_args()
    if not 1 <= args.revision <= 99:
        parser.error('Invalid proposal revision')
    try:
        result = prepare(ROOT, (ROOT / args.binary).resolve(), args.revision, args.analysis_manifest, args.pilot)
    except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f'{error}\n')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
