# flow-core

Pure semantic operations shared by the planner frontends, the engine and the
CLI. No clock, filesystem, process or store. This note covers the parts of the
engine route that live here; older modules keep their own doc comments.

## Ticks

`src/tick.rs` computes schedule ticks over a pinned offset table
(`tick::Offsets`, compiled by `project plan` with
`flow_model::calendar::PinnedCalendar`). A civil time in a gap fires at the
gap's end; one in a fold fires at its first occurrence.

## Slices

`src/slices/` is the partition library for R32-M4-01 (PT-02). It owns keys,
windows, selections and mappings. It does not own store rows, plan documents
or admission.

| File | Owns |
| --- | --- |
| `key.rs` | The key charset (`[A-Za-z0-9_.:-]`, `|` only between multi dimensions, 128 bytes). Time keys are formatted and parsed only here: day and week `2024-11-03`, month `2024-11`, hour the UTC start `2024-11-03T05:00Z` |
| `time.rs` | `TimeDomain` (hour, day, week, month; timezone, `offset_s`, required `week-start`, month `day` clamped to the month's end) over `tick::Offsets`. Windows, `containing`, `next`, `previous`, `shift`, horizon |
| `domain.rs` | `Domain` (time, static, dynamic, multi), the `Domains` registry, the `Membership` input, `Extent`, `SliceState`, order keys, `check_bindings` |
| `selection.rs` | `context.partitions` parsing, canonical JSON, validation, `page` |
| `mapping.rs` | `Mapping`, `infer`, `validate`, `map_slices`, `lies_before` |
| `cycle.rs` | `check_cycles` (`PARTITION_CYCLE`) |
| `diagnostic.rs` | `Code`, `Diagnostic`, `Error` |

The rules:

- **Windows.** Day, week and month windows are half-open UTC intervals between
  two civil boundaries, each resolved by `Offsets::resolve`, the schedule
  rule. So a day has 23, 24 or 25 hours (24.5 or 23.5 for Lord Howe), and a
  civil day that is skipped entirely (Apia, 2011-12-30) has no partition.
- **Hours** are the maximal UTC intervals with a constant civil hour and UTC
  offset. A fold gives two partitions with distinct UTC keys, a gap gives
  none, and a half-hour shift gives one short partition. Time keys sort
  chronologically as bytes.
- **Horizon.** A window that needs the table past either end is
  `PARTITION_HORIZON`, never extrapolated. `Offsets::Fixed` is only for `UTC`.
- **Membership is an input.** Time partitions are members once their window
  has ended at `Pinned::cut_s`, or once it has started if the extent sets
  `include_open`. Static members are the definition, and the ordinal is the
  position in it. Dynamic members come from `Membership` (`ordinal`, `after`,
  `last`) at the caller's pinned revision. The library never reads a store.
  The caller's errors pass through as `Error::Membership`.
- **States.** A mapped or selected slice is `required`, `nonexistent` (not a
  member at the pin) or `out_of_range` (outside the asset's `Extent`). A
  mapping that cannot be evaluated is an error, never an empty result.
- **Laziness.** `page` computes one page from its cursor in `O(limit)` steps.
  `all` over a multi domain, or over fixed UTC with no start, is
  `PARTITION_SELECTION_UNBOUNDED`. A multi map evaluates each dimension of the
  given coordinates and checks the product's size before building it.
  `map_slices` fails with `PARTITION_SELECTION_TOO_LARGE` rather than
  truncating.
- **Cycles.** An edge lies before its downstream window when it is
  `window(offset <= -1)` between aligned time domains. Two domains are
  aligned when every downstream boundary is also an upstream one: the same
  key space, or finer upstream windows under the same table. A multi map
  lies before when one of its dimensions does. A cycle is refused unless one
  of its edges lies before.
