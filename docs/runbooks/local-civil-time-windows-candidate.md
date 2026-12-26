> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Local-civil time windows — LF-DX008 development

Select existing sparse tuples using an exact registered TIME_INSTANTS binding:

```json
{
  "axis_binding_id": "partition_time_axis:sha256:<exact-binding>",
  "grain": "HOUR",
  "anchor_local_seconds": "176000",
  "preceding_grains": "2"
}
```

```sh
rflow asset time-window request.json --workspace workspace \
  --profile profiles/candidates/prepared-python-linux.json --candidate-profile --json
```

The anchor uses the existing integer local-clock convention, with no ambient timezone
lookup. HOUR is 3,600 local-clock seconds and DAY is 86,400. For width `w`, the containing
slot begins at `floor_euclid(anchor/w)*w`; the window is half-open from that boundary
minus `preceding_grains*w` through the containing slot's end. Zero preceding slots
still includes the containing slot. Negative epochs use Euclidean floor, not truncation.
These are local-clock slots, not previous available partitions or fixed UTC durations.

Native validation authenticates the exact binding, sparse space and full typed membership
closure at the snapshot cut. It then proves the entire local window inside the calendar's
conservative horizon before intersecting all UTC offset intervals. A 23/25-hour day,
non-hour transition or multi-branch fold retains its actual intervals. Touching UTC
intervals keep offset-transition boundaries; no arbitrary fold branch is selected.

The subset includes only explicit member indices. Tenants sharing an instant remain
distinct indices; missing tuples are never manufactured. `calendar_selection` distinguishes
NO_UTC_CANDIDATES from HAS_UTC_INTERVALS with an empty sparse subset. Neither is a data
completeness determination. Full trailing duration is handled arithmetically, without
enumerating seconds, slots or Cartesian domains.

The response is REGISTERED_TIME_WINDOW_PREVIEW. It preserves binding/space/calendar/source
and horizon provenance, but does not grant execution, perform checks or publication,
evaluate accepted coverage or instantiate dependency/repair edges. Invoking a selected
tuple remains the existing explicit partition-invocation API.

HOUR/DAY are this increment's supported grains; arbitrary business/calendar periods
remain separate. The later [time2 candidate](future-calendar-bindings-candidate.md)
adds finite POSIX future rules without changing these grain meanings. Unsupported horizons refuse
rather than silently clipping a query into a smaller successful window. Arithmetic that
cannot represent the final i64 endpoints refuses without wrapping or saturation.

Initial [diagnostics](../../qualification/progress/LF-DX008/windows-v1/feedback.json) retain
test-envelope/exit-code/interval-count mistakes and a correctly refused out-of-horizon
fixture. The corrected positive retains the same query with an explicitly larger proven
horizon. The [persisted v3 campaign](../../qualification/progress/LF-T011/time-windows-development-v3/receipt.json)
passes all 48 commands, 408 Python tests, 327 Rust tests and 4 doctests. The
[independent review](../../qualification/reviews/LF-DX008/time-windows-development-review.md)
accepts this bounded preview at its recorded cut. V1 remains failed for formatting;
V2 is unavailable and unaccepted. Native dependency consumption, predecessor state,
POSIX rules and broader support/capacity reconciliation remain LF-DX008 work.
