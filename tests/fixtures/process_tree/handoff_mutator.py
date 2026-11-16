"""Last-writer witness: parent observes this process exit before verification."""
import os
from pathlib import Path
import sys

path=Path(sys.argv[1])
with path.open('r+b',buffering=0) as stream:
    stream.seek(-1,2);last=stream.read(1);stream.seek(-1,2)
    stream.write(bytes([last[0]^1]));os.fsync(stream.fileno())
print('FINAL_BYTE_MUTATED',flush=True)
