"""Executable architecture guard: data contracts never embed physical providers."""
from pathlib import Path
import unittest
ROOT=Path(__file__).resolve().parents[2]
class ProviderArchitecture(unittest.TestCase):
    def test_pure_and_writer_layers_do_not_embed_or_dispatch_physical_providers(self):
        forbidden=('http_version.py','text_summary.py','rustflow.http-version','rustflow.local-text','rustflow_builtin')
        for crate in ('flow-model','flow-core','flow-store'):
            for path in (ROOT/'crates'/crate/'src').rglob('*.rs'):
                text=path.read_text()
                for literal in forbidden:self.assertNotIn(literal,text,str(path.relative_to(ROOT)))
    def test_ordinary_executor_does_not_carry_provider_branches(self):
        text=(ROOT/'python/rustflow_worker/task.py').read_text()
        self.assertNotIn('DRIVER_CODE',text)
        self.assertNotIn('driver_authorization',text)
