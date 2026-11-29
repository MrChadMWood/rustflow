> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Network-denied scalar workflow fixture

LF-T008's offline oracle uses the already-prepared interpreter and the native
builder/workflow examples under a disposable Linux network namespace. The test
prefix is `/usr/bin/unshare --user --map-root-user --net --`; the helper bytes must
match `contracts/namespace-helper.json`. No installation, host routes, firewall,
system environment or global network settings are changed.

`tools/tests/test_python_workflow.py` exercises three boundaries:

* A host-loopback listener is reachable before isolation. Builder import, both
  fresh worker imports and both task bodies observe a different network namespace,
  only the `lo` interface, denied host-loopback connections and `ENETUNREACH` to
  the documentation address `192.0.2.1:9`. The scalar chain commits 7→8 in one
  Run/Plan; native inspection works after source removal with no Python PATH or
  valid interpreter. The host listener remains reachable afterward and received
  no unexpected connections.
* Omitting isolation causes the very same import probe to connect to the host
  listener and reject. No Definition or committed construction is created; the
  durable construction intent remains for diagnosis.
* A task that requires a real TCP connection fails in the denied namespace,
  creates no Result and never admits the consumer. Local successful execution
  cannot conceal a network-dependent preparation/download path.

Network calls here are deliberate fixture probes. This is not packet/syscall
monitoring proving that arbitrary core paths never attempt network calls. Namespace
and connect observations are retained in the workflow evidence packet. No network
restriction is added to the ordinary product profile, and trusted same-user code
is not represented as sandboxed. The helper's existing PID/user qualification is
not automatically a supported-target qualification of this test-only net mode.

Reproduction (from the root, prepared Python and offline Cargo cache):

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_python_workflow.py -k network -v
.venv-dev/bin/python -B tools/record_authoring_progress.py --scope offline-workflow --out qualification/progress/LF-T008/offline-scalar-workflow
```

Missing namespace capability is an explicit test failure, not a skip or a fallback
to unisolated execution. Full Q07/Q10/Q12, builtin file/context integration,
source-to-run public client and release qualification remain separate work.
