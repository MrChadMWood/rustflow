"""Assemble embedded worker fragments for direct protocol tests."""
from pathlib import Path

WORKER = Path(__file__).resolve().parents[2] / 'python/rustflow_worker'


def worker_source(*names: str) -> str:
    return '\n'.join((WORKER / name).read_text(encoding='utf-8') for name in names)
