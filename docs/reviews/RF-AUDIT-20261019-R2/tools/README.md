# Included tools

All tools use only the Python standard library (Python 3.11+).

`verify_package.py` checks this fixed artifact package only; no writes, network, subprocess or project-code import. PASS is not native qualification or handoff adoption.

`probe_sdk.py PROJECT_ROOT` intentionally imports trusted project SDK source and emits observations, including finding_reproduced. A zero exit means the probes completed, not that the reported defects are fixed.

`probe_executor_gates.py PROJECT_ROOT` executes trusted worker function definitions and stops at their first field check; no native launch, credentials, network or SDK loading. Its cases only check field-gate shape.

These are audit aids, not a new installed project testing or agent-memory framework. Integrate meaningful regression tests into the existing suites instead of making these probes release gates.
