# Offline plan: PostgreSQL recovery reserve

This disposable R32-M2-01 fixture isolates a connection-admission question
from worker allowances, native replay, and product recovery. Print the full
setup and ordered probe plan from the fixture tooling checkout:

```sh
python3 -I -B tools/recovery_reserve_fixture.py --ordinary-slots 2
```

This command emits JSON and has no service, filesystem, Docker, or network
side effects. `--ordinary-slots` accepts 2–12. Choose a cached stock
`postgres:16.4` image, local Docker, a new private allocation, and capacity
for 1 CPU, 320 MiB of container memory and a 128 MiB PGDATA tmpfs. Do not
pull an image, publish a port, or reuse an existing cluster. The fixture is
socket-only inside a container with `--network=none`. Use separate fresh
SCRAM credentials for the non-admin roles and peer auth for `postgres`
using the container's own PostgreSQL OS account. The plan contains psql
variables, not passwords. Validate the actual server version and settings.

| Lane | Held slots (default) | Fixture roles |
| --- | ---: | --- |
| Ordinary | 2 | `fixture_producer`: 1; `fixture_holder`: 1. With a larger budget, scale only holders. `fixture_overflow` has its own credential for the positive preflight and one subsequently denied startup; it is not a third allotment. |
| Control | 1 | `fixture_control`: 1 |
| Recovery | 2 | `fixture_discovery`: 1; `fixture_replay`: 1 |
| Admin | 1 | Socket peer `postgres`: setup exits before probes; observer enters last. This is a harness limit, not a superuser role cap. |

Default settings are `max_connections=6`, `reserved_connections=3`, and
`superuser_reserved_connections=1`. Only control/discovery/replay get
`pg_use_reserved_connections`, and their fixture role connection limits
total three. PostgreSQL's reserved band is **shared**, not divided by lane.
The ordered test controls occupied capacity and tests positive progress; a
configuration print, local launcher allowance, or role membership alone
does not prove that progress. Planned physical start attempts include setup,
the overflow preflight, and the denied startup (nine attempts at the default
size); there is no retry/reconnect or budget refund.

The producer commits an inventory record and matching fixture receipt in
one transaction without any read or replay grant. The launcher retains
the producer, all ordinary holders, and the control session, then requires
the preflighted overflow role's fresh startup to hit PostgreSQL's reserved
connection denial. Without closing those held sessions, it opens separate
discovery and replay owners and finally the admin observer. The discovery
owner must read exactly `commit-1` from inventory; the independent replay
owner must read exactly `accepted:version-1` for that receipt key. Cross-role
queries and the replay mutation must fail with `42501`, and control and admin
must complete positive SQL exchanges with both recovery sessions still live.
Commands and expected results are in the JSON plan.

The fixtures in this plan use small synthetic SQL rows. They do not run a
RustFlow worker, replay native completion, exercise a cross-host link, or
inject a lost ACK. A positive result would show the stock PostgreSQL
fixture mechanism under measured session occupancy, not establish production
provisioning, permission to repeat work, or release qualification. Absence
from `pg_stat_activity`, loss of a connection, and a missing receipt are
not release or rollback evidence.
