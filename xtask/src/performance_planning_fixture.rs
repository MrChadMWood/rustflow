//! Fixed PB-02 reference closure and real history validation, not a native planner.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
};
use flow_model::{Error, Limits, identity, value::exact_fields};
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, VecDeque},
    ffi::OsString,
    path::PathBuf,
    process::ExitCode,
};

pub const ARTIFACT: &str = "benchmarks/fixtures/planning-v6.json";
const N: usize = 10000;
const HISTORY_TAG: u32 = 0x554e524c;
fn sha(bytes: &[u8]) -> String {
    identity::blob_digest(bytes)[7..].to_owned()
}
fn canonical(value: &Value) -> Result<Vec<u8>, Error> {
    identity::canonical(
        value,
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )
}
fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(value.as_object().ok_or(Error("INVALID_PB02_CASE"))?, names)
        .map_err(|_| Error("INVALID_PB02_CASE"))
}
fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("INVALID_PB02_CASE"))
}
fn edges() -> Vec<(u16, u16)> {
    let mut result = Vec::with_capacity(20000);
    for source in 0..N {
        for distance in [1, 2] {
            if source + distance < N {
                result.push((source as u16, (source + distance) as u16));
            }
        }
    }
    result.extend([(0, 3), (0, 4), (0, 5)]);
    result.sort_unstable();
    result
}
pub fn graph_bytes() -> Vec<u8> {
    edges()
        .iter()
        .flat_map(|(source, target)| source.to_le_bytes().into_iter().chain(target.to_le_bytes()))
        .collect()
}
fn cut(graph: &str, versions: &str) -> Result<String, Error> {
    Ok(sha(&canonical(
        &json!({"graph_sha256":graph,"versions_sha256":versions,"projector":"PB02_REFERENCE_FRONTIER_V1"}),
    )?))
}
pub fn manifest() -> Value {
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_planning_fixture.rs",
            include_bytes!("performance_planning_fixture.rs"),
        ),
        (
            "benchmarks/fixtures/planning-v1.md",
            include_bytes!("../../benchmarks/fixtures/planning-v1.md"),
        ),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
    ];
    let sources: Vec<_> = files
        .iter()
        .map(|(path, bytes)| json!({"path":path,"sha256":sha(bytes),"size_bytes":bytes.len()}))
        .collect();
    let mut data = json!({"schema_version":1,"fixture_kind":"PB02_REFERENCE_GRAPH_NOT_NATIVE_PLANNING","artifact_path":ARTIFACT,
        "definition":{"node_count":N,"edge_count":20000,"graph_sha256":sha(&graph_bytes()),"graph_bytes":80000,
            "topology":"CHAIN_PLUS_DISTANCE_TWO_PLUS_0_TO_3_4_5","edge_encoding":"SORTED_LE_U16_PAIR",
            "tail_control_seed":9900,"tail_affected_nodes":100,"dense_control_seed":0,"dense_affected_nodes":N,
            "history_record_bytes":8,"history_tag":HISTORY_TAG,"history_strata":[1000,10000,100000,1000000],
            "index_cut_kind":"REFERENCE_CUT_NOT_NATIVE_C04_FACT_CUT","projector":"PB02_REFERENCE_FRONTIER_V1",
            "work_scope":"REFERENCE_CLOSURE_NOT_INCLUSIVE_QUERY_OR_NATIVE_PERFORMANCE"},"source_files":sources});
    data["fixture_identity"] = json!(format!(
        "fixture:sha256:{}",
        sha(&canonical(&data).expect("fixed bounded planning definition"))
    ));
    data
}
pub(crate) fn validate_artifact(
    root: &EvidenceRoot,
    remaining: &mut usize,
) -> Result<String, Error> {
    let bytes = root.read(ARTIFACT, evidence_io::JSON_CAP.min(*remaining))?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let data = evidence_io::parse(&bytes)?;
    if data != manifest() {
        return Err(Error("STALE_PLANNING_FIXTURE_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_PLANNING_FIXTURE_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(text(&data["fixture_identity"])?.to_owned())
}
pub fn entry(args: Vec<OsString>) -> ExitCode {
    let mut args = args.into_iter();
    let (mut input, mut root, mut document) = (None, None, false);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--input") => &mut input,
            Some("--evidence-root") => &mut root,
            Some("--document-fixture") if !document => {
                document = true;
                continue;
            }
            _ => return usage(),
        };
        if slot.is_some() {
            return usage();
        }
        let Some(path) = args.next() else {
            return usage();
        };
        *slot = Some(PathBuf::from(path));
    }
    let (Some(input), Some(root)) = (input, root) else {
        return usage();
    };
    let result = (|| {
        let bytes = evidence_io::read_bytes(&input, evidence_io::JSON_CAP)?;
        let mut remaining = evidence_io::TOTAL_CAP
            .checked_sub(bytes.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut result = check(
            &evidence_io::parse(&bytes)?,
            &EvidenceRoot::open(&root)?,
            &mut remaining,
            document,
        )?;
        result["input_sha256"] = json!(sha(&bytes));
        Ok::<_, Error>(result)
    })();
    let (mut report, code) = match result {
        Ok(report) => (report, 0),
        Err(error) => (json!({"error":error.0}), 1),
    };
    report["scope"] = json!("PB02_REFERENCE_CLOSURE_ONLY");
    for key in [
        "native_planning_qualified",
        "performance_qualified",
        "execution_authorized",
        "b01_closed",
        "b02_closed",
    ] {
        report[key] = json!(false);
    }
    println!("{report}");
    ExitCode::from(code)
}
fn usage() -> ExitCode {
    eprintln!(
        "usage: xtask performance-fixture planning-check --input PATH --evidence-root PATH --document-fixture"
    );
    ExitCode::from(2)
}

fn check(
    input: &Value,
    root: &EvidenceRoot,
    remaining: &mut usize,
    document: bool,
) -> Result<Value, Error> {
    fields(
        input,
        &[
            "schema_version",
            "purpose",
            "synthetic",
            "fixture_identity",
            "variant",
            "selected_cut",
            "graph",
            "baseline_versions",
            "current_versions",
            "delta_index",
            "history_records",
            "unrelated_history",
        ],
    )?;
    if !document
        || input["schema_version"] != 1
        || input["purpose"] != "REFERENCE_FIXTURE"
        || input["synthetic"] != true
    {
        return Err(Error("REFERENCE_FIXTURE_NOT_NATIVE_PLANNING"));
    }
    if input["fixture_identity"] != manifest()["fixture_identity"] {
        return Err(Error("STALE_PLANNING_FIXTURE_ARTIFACT"));
    }
    let graph = performance::raw_limited(root, &input["graph"], remaining, 80000)?;
    if graph != graph_bytes() {
        return Err(Error("PB02_GRAPH_MISMATCH"));
    }
    let baseline = performance::raw_limited(root, &input["baseline_versions"], remaining, 40000)?;
    let current = performance::raw_limited(root, &input["current_versions"], remaining, 40000)?;
    if baseline.len() != 40000 || current.len() != 40000 {
        return Err(Error("PB02_VERSION_IMAGE_MISMATCH"));
    }
    let mut seeds = Vec::new();
    for (ordinal, (old, new)) in baseline
        .as_chunks::<4>()
        .0
        .iter()
        .zip(current.as_chunks::<4>().0.iter())
        .enumerate()
    {
        let old = u32::from_le_bytes(*old);
        let new = u32::from_le_bytes(*new);
        if old != 1 || ![1, 2].contains(&new) {
            return Err(Error("PB02_VERSION_IMAGE_MISMATCH"));
        }
        if old != new {
            seeds.push(ordinal);
        }
    }
    let variant = text(&input["variant"])?;
    if match variant {
        "UNCHANGED" => !seeds.is_empty(),
        "TAIL_ONE_PERCENT" => seeds != [9900],
        "DENSE_ROOT_CHANGE" => seeds != [0],
        "EXPLICIT_CONTROL" => false,
        _ => true,
    } {
        return Err(Error("PB02_SCENARIO_MISMATCH"));
    }
    let index = performance::json_reference(root, &input["delta_index"], remaining)?;
    fields(
        &index,
        &[
            "schema_version",
            "projector",
            "graph_sha256",
            "baseline_sha256",
            "current_sha256",
            "baseline_cut",
            "fact_cut",
            "dirty_seeds",
        ],
    )?;
    let graph_sha = sha(&graph);
    let old_sha = sha(&baseline);
    let new_sha = sha(&current);
    let fact_cut = cut(&graph_sha, &new_sha)?;
    if index["schema_version"] != 1
        || index["projector"] != "PB02_REFERENCE_FRONTIER_V1"
        || index["graph_sha256"] != graph_sha
        || index["baseline_sha256"] != old_sha
        || index["current_sha256"] != new_sha
        || index["baseline_cut"] != cut(&graph_sha, &old_sha)?
        || index["fact_cut"] != fact_cut
        || input["selected_cut"] != fact_cut
    {
        return Err(Error("STALE_REFERENCE_INDEX"));
    }
    let declared = index["dirty_seeds"]
        .as_array()
        .filter(|rows| rows.len() <= N)
        .ok_or(Error("STALE_REFERENCE_INDEX"))?;
    let mut declared_ids = Vec::new();
    let mut unique = BTreeSet::new();
    for id in declared {
        let ordinal = id
            .as_u64()
            .filter(|id| *id < N as u64)
            .ok_or(Error("STALE_REFERENCE_INDEX"))? as usize;
        if !unique.insert(ordinal) {
            return Err(Error("STALE_REFERENCE_INDEX"));
        }
        declared_ids.push(ordinal);
    }
    declared_ids.sort_unstable();
    if declared_ids != seeds {
        return Err(Error("STALE_REFERENCE_INDEX"));
    }
    let history_records = input["history_records"]
        .as_u64()
        .filter(|n| [1000, 10000, 100000, 1000000].contains(n))
        .ok_or(Error("PB02_HISTORY_STRATUM_MISMATCH"))?;
    if input["unrelated_history"]["size_bytes"] != history_records * 8 {
        return Err(Error("PB02_HISTORY_MISMATCH"));
    }
    let history_limit =
        usize::try_from(history_records * 8).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let history =
        performance::raw_limited(root, &input["unrelated_history"], remaining, history_limit)?;
    if history.len() as u64 != history_records * 8 {
        return Err(Error("PB02_HISTORY_MISMATCH"));
    }
    let mut history_checked = 0_u64;
    for (ordinal, row) in history.as_chunks::<8>().0.iter().enumerate() {
        let id = u32::from_le_bytes(
            row[..4]
                .try_into()
                .map_err(|_| Error("PB02_HISTORY_MISMATCH"))?,
        );
        let tag = u32::from_le_bytes(
            row[4..]
                .try_into()
                .map_err(|_| Error("PB02_HISTORY_MISMATCH"))?,
        );
        if id as usize != ordinal || tag != HISTORY_TAG {
            return Err(Error("PB02_HISTORY_MISMATCH"));
        }
        history_checked += 1;
    }
    let mut outgoing = vec![Vec::new(); N];
    let mut incoming = vec![Vec::new(); N];
    for (source, target) in edges() {
        outgoing[usize::from(source)].push(usize::from(target));
        incoming[usize::from(target)].push(usize::from(source));
    }
    let mut sparse = vec![false; N];
    let mut queue = VecDeque::new();
    for seed in &seeds {
        sparse[*seed] = true;
        queue.push_back(*seed);
    }
    let (mut node_visits, mut edge_visits) = (0_u64, 0_u64);
    while let Some(source) = queue.pop_front() {
        node_visits += 1;
        for target in &outgoing[source] {
            edge_visits += 1;
            if !sparse[*target] {
                sparse[*target] = true;
                queue.push_back(*target);
            }
        }
    }
    let mut full = vec![false; N];
    for seed in &seeds {
        full[*seed] = true;
    }
    let mut full_edges = 0_u64;
    for target in 0..N {
        for source in &incoming[target] {
            full_edges += 1;
            full[target] |= full[*source];
        }
    }
    if full != sparse {
        return Err(Error("REFERENCE_CLOSURE_DISAGREEMENT"));
    }
    let affected: Vec<_> = (0..N).filter(|id| sparse[*id]).collect();
    let bytes: Vec<_> = affected
        .iter()
        .flat_map(|id| (*id as u16).to_le_bytes())
        .collect();
    Ok(
        json!({"fixture_identity":input["fixture_identity"],"variant":variant,"dirty_seed_count":seeds.len(),
        "affected_nodes":affected.len(),"affected_ordinals":affected,"affected_sha256":sha(&bytes),"reference_oracles_agree":true,
        "fixture_admission":{"graph_bytes_verified":graph.len(),"version_values_compared":N,
            "history_bytes_read":history.len(),"history_rows_checked":history_checked,"adjacency_edges_built":20000},
        "incremental_reference":{"node_visits":node_visits,"child_edges_visited":edge_visits,"history_rows_traversed":0},
        "full_reference":{"node_visits":N,"parent_edges_visited":full_edges,"history_rows_checked":history_checked},
        "history_validation_and_full_reference_share_one_physical_pass":true,
        "work_scope":"REFERENCE_TRAVERSAL_ONLY_NOT_WHOLE_QUERY_COST","native_store_plan_timing":"NOT_RUN"}),
    )
}
