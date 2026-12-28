"""Candidate profiles for fixtures whose oracle is not elapsed time.

The builder candidate bounds a reader at `reader_lifetime_ms` (1024 ms), a
task at `task_deadline_ms` (3 s) and an owner at `invocation_deadline_ms`
(10 s), all on the wall clock. These are that candidate's settings, not
product semantics. A test that runs real `rflow` commands and Python children to
prove retention, replay, identity, refusal or rollback can spend them on a
loaded host before its oracle is reached, and then fails with a false
`ARTIFACT_DEADLINE`, `TASK_DEADLINE` or `INVOCATION_DEADLINE`.

Such a test states the limits it needs: its fresh workspace binds the candidate
with only these three wall-clock lifetimes raised to finite values, under a
recomputed profile identity. Every work, byte, row, depth, worker, log and IPC
limit is unchanged, and so is every other timing limit (handshake, grace stop,
force reap). This mirrors the native `crate::test_profiles` fixture profile.
A test whose subject is one of these deadlines keeps the candidate values and
is never marked; in a marked class it is marked `wall_clock_subject`. A test
that derives its own profile from the candidate applies
`raise_wall_clock_limits` to that document when it is marked, so the builder
(`BUILDER_DEADLINE`, bounded by the task and owner deadlines), task and owner
lifetimes are raised there too.
"""
import json
from pathlib import Path

from identity_reference import content_id

# Same finite values as the native fixture profile (flow-store
# `test_profiles`); the task deadline stays below the owner deadline, as the
# execution policy requires.
WALL_CLOCK_LIMITS = {
    'reader_lifetime_ms': '300000',
    'task_deadline_ms': '300000',
    'invocation_deadline_ms': '900000',
}

# A command's own invocation policy also bounds its segments and the whole
# invocation on the wall clock. A marked test that declares one raises both
# deadlines within the raised owner deadline (the policy's segment may not
# exceed the profile's `invocation_deadline_ms`); maximum_segments, the clock
# kind and the recovery rule are unchanged.
WALL_CLOCK_POLICY = {
    'overall_deadline_ms': '2700000',
    'segment_deadline_ms': WALL_CLOCK_LIMITS['invocation_deadline_ms'],
}


def wall_clock_incidental(test):
    """Mark a test (or TestCase class) whose oracle is not elapsed time."""
    test.wall_clock_incidental = True
    return test


def wall_clock_subject(test):
    """Mark a test method whose subject is a wall-clock deadline.

    It keeps the candidate lifetimes even inside a `wall_clock_incidental`
    class.
    """
    test.wall_clock_incidental = False
    return test


def is_wall_clock_incidental(case):
    method = getattr(case, case._testMethodName, None)
    marked = getattr(method, 'wall_clock_incidental', None)
    if marked is not None:
        return marked
    return bool(getattr(case, 'wall_clock_incidental', False))


def wall_clock_policy(case, policy):
    """`policy` for `case`: with its deadlines raised when the case is marked."""
    return dict(policy, **WALL_CLOCK_POLICY) if is_wall_clock_incidental(case) else policy


def raise_wall_clock_limits(document):
    """The profile document with only the wall-clock lifetimes raised."""
    raised = {key: value for key, value in document.items() if key != 'profile_id'}
    raised['limits'] = dict(document['limits'], **WALL_CLOCK_LIMITS)
    raised['profile_id'] = content_id('profile', raised)
    return raised


def write_wall_clock_profile(candidate, destination):
    """Write the raised profile of `candidate` to `destination` and return it."""
    destination = Path(destination)
    document = raise_wall_clock_limits(json.loads(Path(candidate).read_text()))
    destination.write_text(json.dumps(document))
    return destination


def bound_profile(case, candidate, directory):
    """The profile a fresh workspace of `case` binds.

    `candidate` itself, or for a `wall_clock_incidental` case its raised copy
    written to `directory`, named after the candidate so that one case can
    bind several.
    """
    candidate = Path(candidate)
    if not is_wall_clock_incidental(case):
        return candidate
    return write_wall_clock_profile(candidate, Path(directory) / f'wall-clock-{candidate.stem}.json')
