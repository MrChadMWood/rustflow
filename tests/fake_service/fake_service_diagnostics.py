"""Retain fresh test diagnostics in private scratch, outside the fixture lifecycle."""

import json
from pathlib import Path
import sys
import tempfile


def diagnostic_directory(prefix):
    root = Path(tempfile.mkdtemp(prefix=prefix))
    print(f"fake_service_diagnostics={root}", file=sys.stderr)
    return root


def preserve_transcript(prefix, transcript):
    root = diagnostic_directory(prefix)
    (root / "transcript.json").write_text(json.dumps(transcript, indent=2))
