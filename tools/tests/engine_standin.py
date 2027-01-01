"""Tests that stand in for the engine patch ``subprocess.run``. A run or
resume launch holds the engine's standard input open through
``rflow.local._watched`` instead; `watched_through_run` sends that launch to
the same patched ``subprocess.run``, with the plan frame as its input."""

from unittest.mock import patch

from rflow import local


def _through_run(command, frame, *, stdout, stderr):
    return local.subprocess.run(command, input=frame, stdout=stdout, stderr=stderr, check=False)


def watched_through_run():
    """A patcher for a test module's ``setUpModule``/``tearDownModule``."""
    return patch("rflow.local._watched", _through_run)
