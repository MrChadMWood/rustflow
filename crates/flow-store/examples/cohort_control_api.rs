//! Public portable conversion/read/allowlist witness, never a native V2 writer.
use flow_model::{
    Error,
    expansion_seal::{WorkflowExpansionContract as Contract, WorkflowExpansionRecord as Record},
    identity, json, profile,
};
use serde_json::{Value, json as object};
use std::{
    fs::{self, File},
    io::Read,
    path::Path,
};
fn read(path: &str, cap: usize) -> Result<Vec<u8>, Error> {
    let mut b = Vec::new();
    File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(cap as u64 + 1)
        .read_to_end(&mut b)
        .map_err(|_| Error("INPUT_IO"))?;
    if b.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(b)
}
fn run() -> Result<Value, Error> {
    let a: Vec<_> = std::env::args().collect();
    if a.len() != 6 {
        return Err(Error("ARGUMENTS"));
    }
    let p = profile::parse(&read(&a[3], 65536)?, true)?;
    match a[1].as_str() {
        "convert" | "malform" => {
            let original = json::parse(&read(&a[4], p.limits.bytes)?, p.limits)?;
            Record::parse(&original, p.limits)?;
            let mut payload = original["payload"].clone();
            let count = payload["templates"]
                .as_array()
                .ok_or(Error("ARGUMENTS"))?
                .iter()
                .try_fold(0u64, |sum, t| {
                    sum.checked_add(
                        t["candidate_count"]
                            .as_str()
                            .and_then(|s| s.parse().ok())
                            .ok_or(Error("ARGUMENTS"))?,
                    )
                    .ok_or(Error("RESOURCE_LIMIT"))
                })?;
            payload["format_version"] = 2.into();
            payload["kind"] = "WORKFLOW_KEYED_EXPANSION_COHORT:2".into();
            payload["graph_policy"] =
                "CONSERVATIVE_CUMULATIVE_ORIGINAL_CANDIDATE_FAMILIES:2".into();
            payload["generation"] = object!({"plan_digest":format!("sha256:{}","b".repeat(64)),"index":"0","prior_seals":[]});
            payload["aggregate"] = object!({"candidate_count":count.to_string(),"row_bytes":"17"});
            if a[1] == "malform" {
                payload["aggregate"]["candidate_count"] = "0".into();
                let error = Contract::parse(&payload, p.limits)
                    .err()
                    .ok_or(Error("EXPECTED_MODEL_REFUSAL"))?;
                let record = object!({"schema_version":1,"record_type":"expansion","record_id":identity::content_id("expansion",&payload,p.limits)?,"payload":payload});
                let out = object!({"record":record,"contract_id":identity::content_id("contract",&payload,p.limits)?,"model_error":error.0});
                fs::write(
                    &a[5],
                    serde_json::to_vec_pretty(&out).map_err(|_| Error("OUTPUT_IO"))?,
                )
                .map_err(|_| Error("OUTPUT_IO"))?;
                return Ok(out);
            }
            let contract = Contract::parse(&payload, p.limits)?;
            let record = Record::new(&contract, p.limits)?;
            let out = object!({"record":record.record(),"contract_id":contract.contract_id(),"portable_only":true});
            fs::write(
                &a[5],
                serde_json::to_vec_pretty(&out).map_err(|_| Error("OUTPUT_IO"))?,
            )
            .map_err(|_| Error("OUTPUT_IO"))?;
            Ok(out)
        }
        "read" => {
            let mut outcomes = Vec::new();
            for _ in 0..2 {
                let snapshot = flow_store::Snapshot::open(Path::new(&a[2]), &p)?;
                for _ in 0..2 {
                    outcomes.push(match snapshot.workflow_expansion_seal(&a[4]) {
                        Ok(v) => object!({"value":v}),
                        Err(e) => object!({"error":e.0}),
                    });
                }
            }
            Ok(object!({"reads":outcomes}))
        }
        "asset" => {
            let input = json::parse(&read(&a[4], p.limits.bytes)?, p.limits)?;
            let record = &input["record"];
            Record::parse(record, p.limits)?;
            let mut store = flow_store::Store::open(Path::new(&a[2]), &p)?;
            let intent = format!("command:r128:{}", "ac".repeat(16));
            let result = store.register_asset_record(&store.stamp(), &intent, record);
            Ok(object!({"model_valid":true,"error":result.err().map(|e|e.0)}))
        }
        _ => Err(Error("ARGUMENTS")),
    }
}
fn main() {
    match run() {
        Ok(v) => println!("{v}"),
        Err(e) => {
            eprintln!("{}", e.0);
            std::process::exit(1);
        }
    }
}
