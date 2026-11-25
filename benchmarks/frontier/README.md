# Portable frontier scaling

This benchmark measures the current `flow_model` JSON-to-frontier operation,
including selection and reconstruction on each call. It does not time a native
writer, physical task execution or delta scheduling. It uses two builds of the
same implementation: the default release build times the operation without any
counter hooks; the `frontier-observer` build counts specific visits and does not
report timings. Neither build uses copies of model modules.

From the workspace root, use a prepared Cargo cache and a fresh output directory:

```sh
out=$(mktemp -d)
input=benchmarks/frontier
for mode in series plan; do
    case $mode in
        series) spec=protocol-v1.json ;;
        plan) spec=plan-v1.json ;;
    esac
    cargo run --locked --offline -p flow-model --features frontier-observer \
        --example frontier_scaling -- "$mode" "$input/profile-v1.json" \
        "$input/$spec" "$out/$mode-counts.json"
    cpu=$(python3 -c 'import os; print(min(os.sched_getaffinity(0)))')
    CARGO_INCREMENTAL=0 taskset -c "$cpu" cargo run --locked --offline --release \
        -p flow-model --example frontier_scaling -- "$mode" "$input/profile-v1.json" \
        "$input/$spec" "$out/$mode-timing.json"
done
```

Both builds check complete ready/blocked sets against independent topological
evaluation, use the scan-to-fixed-point reference on small untargeted cases, and
check exact work-budget acceptance and one-below refusal. Compare each series
row's input and callback-stream digests, ready and blocked sets, and each chain
invocation's total work across builds. For `plan`, compare the complete records
and callback-stream digest. A separate oracle covers every static, unpartitioned,
unmapped EXECUTE unit and explicitly selected unit exactly once, checking its
complete wire fields, dependencies, eligibility and reason arguments. It does not
independently verify record identities or policy/run envelopes. The instrumented
run checks structural frontier bounds; the uninstrumented run checks timing calibration and dispersion
and retains all measured batches. The plan constructor reports one uninstrumented
duration, not a timing distribution.

This is the maintained successor to the LF-T014 A14 model-only measurement. It
keeps the original graph sizes, completion-slot sweep, timing thresholds and
candidate profile (SHA-256 `f94b6da329e2fbec85c4fe11e553f54fe55956988d422f2963650921e2b95181`).
The small-selection case now uses a three-task ancestor closure alongside a large
unselected chain to distinguish selected visits from full graph admission. The
plan input retains the definition, command and record references consumed by the
constructor from the 16-node mixed explicit-port case (original SHA-256
`0779fd1929b246121f6c14c92a620b6d519479b033ee505432915dda0ef658d8`). The
public authoring/compile and execution experiments are separate from these model
measurements. No result here qualifies a profile, product release or wider path.
