# Finite POSIX calendar-rule foundation

## User journey and boundary

An operator pins ordinary TZif bytes and a finite execution horizon beyond the
last stored transition, for example daily tasks after 2037. The exact footer must
determine future offsets, folds and gaps. A prepared Python date calculation can
wire tasks, but cannot replace the native engine's pinned calendar attestation.
This belongs in the existing portable calendar compiler, not a provider, second
scheduler, timezone service or host timezone-database lookup.

`calendar::posix::PosixTimeZone` supplies portable rule semantics. The explicit
`PinnedCalendar::from_tzif_with_future_rules` API now joins those semantics to
validated TZif v2/v3 bytes. The portable legacy `PinnedCalendar::from_tzif` still
refuses every nonempty footer with `UNSUPPORTED_CALENDAR_FUTURE_RULES`. Native
`partition-time:2` callers now explicitly select `compile_with_future_rules`;
time1 stores retain their matched readers. Root `todo.md` is the sole
live task-status ledger.

## Portable meaning

The closed grammar admits explicit standard/DST names and POSIX west-positive
offset spelling; stored offsets have UTC-to-local sign. DST requires explicit
start/end rules rather than an ambient default. It supports `Jn` (one-based,
excluding leap day), `n` (zero-based, including leap day) and `Mm.w.d` (week 5
means the last matching weekday). Transition time defaults to 02:00 and uses the
pre-transition offset. Version 3 additionally permits signed, extended transition
hours through 167; standard offsets remain within the POSIX 24-hour grammar.
Quoted names admit letters/digits/plus/minus, not arbitrary punctuation.

Compilation expands only a finite UTC horizon plus adjacent years needed for
southern-hemisphere state and signed transition spill. Gregorian calculations use
wide integer arithmetic, including negative epochs and i64-edge horizons. Event
storage, sorting, visits and interval growth consume the same caller allowance;
huge annual expansions refuse before proportional allocation. Exact callbacks
propagate their own failures. Coincident transition instants refuse ambiguity.

## Independent oracle and retained disagreement

`tools/prepare_posix_calendar_fixture.py` uses libc `tzset`/`localtime` over explicit
POSIX strings in the verification process only, restoring its environment. Every
DST case supplies dates; a nonexistent TZDIR prevents host rule fallback. It also
records Python `ZoneInfo.from_file` results over supplied synthetic TZif bytes.
There is no ambient timezone database in the native implementation.

The original `tests/fixtures/partitions/posix-calendar-oracle.json` and failed
`target/posix-calendar-model-v1.log` are retained. The installed Python oracle
disagrees on zero-based numeric day 59 and leap-year `J59`. Do not move the native
boundaries to match that discrepancy: the explicit POSIX day definitions and libc
agree. `posix-calendar-libc-v2.json` retains both oracle outputs, including those
disagreements. Separate exact February-28/29/March-1 and day-0 tests guard this
distinction. The grammar is documented in the Linux `tzset(3)` manual:
<https://man7.org/linux/man-pages/man3/tzset.3.html>.

## Native activation and remaining evidence

The opt-in API preserves the explicit prefix and validates the last stored offset
against the footer at that boundary. A contradictory or unspecified boundary
refuses. With no explicit transitions the footer governs all time, and unused table
placeholders do not constrain its local horizon. Before the first explicit
transition the existing conservative refusal remains. Empty footers retain exact
legacy identity, intervals and callback charge streams; they do not extrapolate.
Nonempty footers use descriptor kind `PINNED_TZIF_CALENDAR_V2` and mode
`POSIX_TZIF_V2_V3_FINITE`, bound to the entire original byte digest and horizon.

The composed portable control compiles an explicit prefix plus six years of
future rules and then resolves a future gap, both fold branches and both actual
23/25-hour local-day windows under one allowance (2,313 work units, exact/
one-short/zero/fresh and every callback). Event storage and explicit-plus-future
output intervals share aggregate bounds. This is not native workspace capacity.

Native registration, point/window inspection and invocation reconstruction now
select the opt-in compiler behind the required `partition-time:2` boundary. Both
directions of crossed time1/time2 access refuse without mutation; invocation3,
window1 and physical SQL remain equal in the isolating compatibility fixture.
See [the implementation decision](../decisions/RF-SDK-FIRST-002/FUTURE_RULE_CALENDARS.md).
The candidate has native refusal/correction, sparse tenants/fold/gap inspection,
actual Python workers through the thin SDK, complete persisted coordinates and
source-free replay controls. A warmed native future pin cannot lend registration
authority to an original cut before the binding's birth.
Keep leap-second and unsupported-version refusals honest. Exercise actual
registration, public point/window queries, mapped/required-window execution and
source-free original-cut reconstruction under unchanged whole-operation limits.
Portable oracle tests do not discharge native capacity or task-exit obligations.
The composed future-rule Python→prepared-YAML thin-SDK path now completes both
histories in one workspace under unchanged budgets, retaining equal Results,
distinct hourly coordinates, exact V2 pins, physical materializations and
source-free replay. Identical source/horizon calendar computations share the
existing operation cache, but membership and original-cut proofs remain separate.
An unnecessary per-coordinate boolean memo was removed: the independently cached
space/TIME proofs and each member check still run. This establishes only the
recorded finite fixture/profile capacity. Independent actual-packet review remains
separate from implementation and passing focused controls.
