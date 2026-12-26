# Monthly calendar windows (explicit candidate contract)

LF-T028 extends the existing required input window grammar with `grain: MONTH`.
Select `rflow init --monthly-calendar-windows` on a **fresh** workspace. It adds
required `monthly-calendar-windows:1`; ordinary initialization remains unchanged.
There is no in-place upgrade. A predecessor reader must refuse this required
meaning, even when the workspace contains no monthly records yet.

Python `RequiredInputWindow` and prepared YAML `input_windows` use identical fields:

```yaml
input_windows:
  monthly:
    input_names: [first, second]
    window:
      axis_binding_id: 'partition_time_axis:sha256:<registered binding digest>'
      grain: MONTH
      anchor_local_seconds: '1707955200'
      preceding_grains: '1'
```

The anchor is a signed canonical i64 **local civil coordinate** (seconds from
1970-01-01 on the local clock), not a UTC instant. This example selects January
and February 2024: `[2024-01-01, 2024-03-01)`. The containing month is included;
`preceding_grains` counts additional months. All four fields are required strings;
null, booleans, integer JSON values, noncanonical decimals and unknown grains
reject. Python uses `RequiredInputWindow(input_names=('first', 'second'),
axis_binding_id=binding, grain='MONTH', anchor_local_seconds='1707955200',
preceding_grains='1')`. Rejection does not mutate public graph candidates.

Gregorian arithmetic supports negative epochs, astronomical year zero and leap
years. Months are not seconds/days of fixed width. Arithmetic is constant work
in the count; final out-of-i64 boundaries reject `INVALID_TIME_WINDOW`. Native
calendar horizon, interval allocation, projection and sparse selection remain
under the inherited finite operation budget. Large valid-but-outside-horizon
windows reject `CALENDAR_HORIZON_UNPROVEN` without month enumeration.

The exact registered TIME binding supplies pinned TZif bytes, finite horizon and
calendar contract/source identities. No ambient timezone resolver participates.
Month boundaries must each have a unique UTC interpretation: gaps reject
`NONEXISTENT_CALENDAR_BOUNDARY`, folds reject `AMBIGUOUS_CALENDAR_BOUNDARY`.
There is no implicit fold choice or shift. Internal offset transitions remain
separate half-open UTC intersections, including non-24-hour days. HOUR/DAY
window set semantics (including multiple fold candidates and empty gaps) and
static selections are unchanged. MONTH is not enabled for predecessor groups;
their retained public grammar still accepts only HOUR/DAY.

`rflow asset time-window QUERY.json` previews the same native selection used for
required mapped-input admission. Ordinary SOURCE execution and saved plans retain
the exact window declaration and pinned task coordinates; compiled calendar and
UTC projection are derived only from retained authenticated binding bytes.
The immutable `WORKFLOW_INTENDED` fact and matched receipt retain a
`monthly_windows` map keyed by task path and window label, including format
version, exact axis/calendar/source identities, local bounds, UTC offset
intersections and sparse subset. Native reads rederive and compare the entire
pin at the original invocation cut; missing, null or substituted pins are
corruption. `rflow asset monthly-windows QUERY.json` accepts the closed query
`{"workflow_id":"command:r128:<workflow id>"}` for passive authenticated pins.
An explicit new binding cannot rewrite old records or authorize execution,
validation, acceptance, completeness, freshness or semantic reuse.

Schema regeneration uses `tools/import_contracts.py` with a `monthly_windows`
adaptation, whole-set prior-output/provenance preflight and provenance installed
last. Only the required-window grain enum grows; predecessor grammar, identity
domains and frozen baseline files are unchanged. Interrupted imports require
restoring a matched output/provenance set, not editing an expected hash.

Backup/inactive restore use the owning native registration and closure readers
for static spaces, mappings, membership and pinned calendars, including orphan
registration/projection controls and retained monthly workflow pins. SQLite
holds their immutable bytes; no ambient timezone file is copied or fetched.
Collection/family backup and unsupported archive/retention scopes continue to
fail closed. Restore remains inactive and inherits no execution authority;
no archive/release qualification follows from this increment.

The source-built two-run Python/YAML recovery fixture exercises two profile
identities. Both runs and original-intent replays succeed under the prepared
Python candidate's 200,000-unit `parser_work` budget, but backup must
authenticate the entire copied cut in one operation. That inventory takes
about 340,000 units on the fixture, so backup refuses without publishing a
destination. A separate workspace initialized with a fixture-only 400,000-unit
budget exercises sealed backup, inactive restore, and exact passive replay of
both original intents. The candidate profile and the native bounds are unchanged.
