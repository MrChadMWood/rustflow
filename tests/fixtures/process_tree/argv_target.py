import json
import os
from pathlib import Path
import sys

handles = {}
for descriptor in os.listdir('/proc/self/fd'):
    try:
        handles[descriptor] = os.readlink('/proc/self/fd/' + descriptor)
    except FileNotFoundError:
        pass  # The directory enumeration's own descriptor has already closed.
Path(sys.argv[1]).write_text(json.dumps({'argv':sys.argv[2:],'canary':os.environ.get('RF_GATE_CANARY'), 'handles':handles}))
