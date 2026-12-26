# Shared deployment execution modes (WP16)

`tests/installed/shared_deployment_modes.py` compares shared, affinity and
owned execution on one PostgreSQL shared deployment. It is the measurement
driver for R32-WP16.

```sh
tests/postgres_shared_deployment_fixture.sh python3.14 -E -s -B \
  tests/installed/shared_deployment_modes.py "$wheel" --rounds 3 --out modes.json
```

## Workload and treatments

One installed wheel, one deployment over verified TLS and two `rflow worker`
processes (`w1`, `w2`, two slots each) that stay up for every sample. The DAG
is skewed: a hot group of eight 0.6 s bodies, a cold group of four 0.15 s
bodies and a sink that takes all twelve values. Each treatment is a policy
published as a new generation of the same deployment:

| Mode | Policy |
| --- | --- |
| `shared` | No route. Either worker claims any task. |
| `affinity` | The hot group prefers `w1` and the cold group `w2` (`prefer`, fallback 2000 ms). Both workers stay hard-eligible. |
| `owned` | The hot and cold groups are owned domains of `w1` and `w2`. |

Treatments run back to back in each round, in an order rotated every round.
A final `owned-takeover` sample drains the hot owner while its group runs,
assigns the domain to a fresh worker `w3`, and measures the handoff from the
drain request to the first hot body on `w3`.

Every sample checks the exact sink value, one accepted attempt per task at
epoch 1, and the mode's constraint: in owned mode every domain task ran on its
owner; in affinity mode a task ran on its preferred worker unless the
fallback had passed (counted as a fallback). All timings come from the
deployment's own attempt and acceptance rows on the database clock.

## Results

Development run, 21 December 2026: CPython 3.14.7, one x86_64 Linux machine
(32 CPUs) shared with other jobs, PostgreSQL 16.4 from the shared deployment
fixture with `fsync=off`, `synchronous_commit=on`, `full_page_writes=on`.
Three rounds; medians over the three samples of each mode.

| Mode | Makespan median (ms) | Makespan CV | Hot queue age p95 median (ms) | Tasks w1 / w2 |
| --- | --- | --- | --- | --- |
| shared | 1773 | 0.007 | 977 | 6–7 / 6–7 |
| affinity | 2784 | 0.005 | 2035 | 6 / 7 (2 fallbacks each sample) |
| owned | 2881 | 0.007 | 2119 | 9 / 4 |

The owned takeover sample finished in 2778 ms; `w3` started its first hot
body 340 ms after the drain request and ran 7 of the 8 hot tasks.

On this workload, sharing both workers is fastest: the skew leaves the cold
owner idle while the hot owner works through its queue, and affinity
recovers part of that only after the fallback delay. Owned mode pays the skew
in full. These modes trade throughput for locality and exclusive ownership;
the numbers show the cost of that trade on a deliberately skewed DAG, not a
ranking for other workloads.

## Limits

- One machine and one server: worker-to-database latency is loopback. This
  is not an independent-host or WAN measurement.
- `fsync=off` on the fixture. Durability is equal across treatments, but the
  absolute commit cost of a production server is not represented.
- Short bodies and twelve tasks per sample. Larger graphs, more workers and
  failure mixes are not measured.
- No threshold is enforced. The driver checks correctness, not speed.
- No SQLite baseline. A SQLite deployment profile serves workers on one
  machine; it is not part of this comparison.

The raw samples are retained with the development evidence
(`evidence/development/r32-stage4-rest/modes.json`, outside the repository).
