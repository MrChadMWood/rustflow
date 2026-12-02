//! Local publication of a read-only native catalog projection.
use super::Success;
use flow_inspect::catalog::{self, FORMAT, MemberKind, PageKind};
use flow_model::{Error, command, identity};
use flow_store::{
    native_history::HistoryArchive,
    native_task::{MAX_CATALOG_BATCHES, SqliteTaskStore},
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

const IO: Error = Error("CATALOG_DESTINATION_FAILED");
mod observed;

#[cfg(test)]
#[test]
#[ignore = "explicit disposable archive export fixture for the static browser integration"]
fn catalog_archive_browser_fixture() {
    use flow_store::native_history::HistoryOutbox;
    let mut store =
        SqliteTaskStore::open(Path::new(&std::env::var_os("CATALOG_TEST_DB").unwrap())).unwrap();
    let archive = HistoryArchive::open(Path::new(
        &std::env::var_os("CATALOG_TEST_ARCHIVE").unwrap(),
    ))
    .unwrap();
    let batch = store.reserve_history(1).unwrap().unwrap();
    let durable = archive.publish(&batch).unwrap();
    if std::env::var_os("CATALOG_TEST_ACK").is_some() {
        store.acknowledge_history(&durable).unwrap();
    }
    println!("CATALOG_FIXTURE_BATCH {}", batch.batch_id);
}

pub(super) fn execute(args: &[OsString]) -> Result<Success, Error> {
    let [verb, db, destination, run, rest @ ..] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let (assets, observation) = match rest.iter().position(|a| a == "--observation") {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };
    let (assets, archive_root, ids) = match assets.iter().position(|a| a == "--archive") {
        Some(i) => {
            let [dir, ids @ ..] = &assets[i + 1..] else {
                return Err(Error("INVALID_ARGUMENTS"));
            };
            if ids.is_empty() || ids.len() > MAX_CATALOG_BATCHES {
                return Err(Error("INVALID_ARGUMENTS"));
            }
            (&assets[..i], Some(Path::new(dir)), ids)
        }
        None => (assets, None, &[][..]),
    };
    if verb != "export-sqlite" || assets.len() > 4 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let run = run.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let mut assets = assets
        .iter()
        .map(|s| {
            s.to_str()
                .map(str::to_owned)
                .ok_or(Error("INVALID_ARGUMENTS"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    assets.sort_unstable();
    if assets.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let mut batches = ids
        .iter()
        .map(|s| {
            s.to_str()
                .filter(|id| flow_model::native_task::valid_digest(id))
                .map(str::to_owned)
                .ok_or(Error("INVALID_ARGUMENTS"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    batches.sort_unstable();
    if batches.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let store = SqliteTaskStore::open_read_only(Path::new(db))
        .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let read = store
        .read_accepted_catalog_run_with_batches(run, &assets, &batches)
        .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
    let observation = observation.map(observed::capture).transpose()?;
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut nonce))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    let generation = format!("native-{}", identity::hex(&nonce));
    let mut manifests = Vec::new();
    if let Some(dir) = archive_root {
        let error = Error("CATALOG_ARCHIVE_UNAVAILABLE");
        let archive = HistoryArchive::open(dir).map_err(|_| error)?;
        for batch in &read.archives {
            let bytes = archive
                .read_acknowledged_manifest(batch)
                .map_err(|_| error)?;
            let reference =
                catalog::member_reference(&generation, MemberKind::ArchiveManifest, &bytes)?;
            manifests.push((bytes, reference));
        }
    }
    let member_count: usize = read.archives.iter().map(|batch| batch.events.len()).sum();
    let mut pages = Vec::new();
    let mut asset_rows = Vec::new();
    let mut attempts = Vec::new();
    let mut receipts = Vec::new();
    for task in read.tasks {
        let completion = task.receipt.completion;
        let invocation = &completion.fence.invocation;
        for (id, status) in task.attempts {
            attempts
                .push(json!({"id":id, "status": format!("{status} (task {})", invocation.task)}));
        }
        // Exact metadata identities used for the cut, not placed on the web.
        receipts.push(json!([
            invocation.revision,
            invocation.task,
            completion.commit,
            completion.outcome,
            completion.status
        ]));
    }
    let run_detail = json!({"id":run,"label":run,"status":"Retained accepted tasks only; overall run state not evaluated",
        "source_url":null,"attempts":attempts,"lineage":null});
    let selected = serde_json::to_vec(&json!([
        "rustflow.sqlite-accepted-catalog/1",
        read.deployment,
        run_detail,
        receipts,
        read.assets,
        read.archives
            .iter()
            .map(|b| (&b.batch_id, &b.manifest))
            .collect::<Vec<_>>()
    ]))
    .map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    let digest = identity::blob_digest(&selected);
    let cut = &digest["sha256:".len()..];
    for (asset, version) in read.assets {
        let detail = seal(
            &mut pages,
            &generation,
            PageKind::AssetDetail,
            json!({
                "id":asset,"label":asset,"status":"Accepted native materialization (metadata only)",
                "source_url":null,"partitions":[{"key":"unpartitioned","version":version,"schema":null,"checks":null}],"lineage":null
            }),
        )?;
        asset_rows.push(json!({"id":asset, "label":asset, "detail":detail}));
    }
    let asset_ranges = ranges(&mut pages, &generation, PageKind::AssetIndex, asset_rows)?;
    let detail = seal(&mut pages, &generation, PageKind::RunDetail, run_detail)?;
    let run_ranges = ranges(
        &mut pages,
        &generation,
        PageKind::RunIndex,
        vec![json!({"id":run,"label":run,"detail":detail})],
    )?;
    let (observation_cut, observed_ranges) = match observation {
        Some(capture) => capture.seal(&mut pages, &generation)?,
        None => (Value::Null, Vec::new()),
    };
    let combined = !observation_cut.is_null();
    let archived = !manifests.is_empty();
    let note = format!(
        "One selected SQLite run's accepted tasks and explicitly selected unpartitioned materializations. Native lineage, checks and schemas not evaluated. {} {}",
        if archived {
            format!(
                "Selected SQL-acknowledged archive manifests cover {member_count} accepted outcomes at the same native read cut; no completeness or archive watermark claimed."
            )
        } else {
            "No archive join.".into()
        },
        if combined {
            "Observation source captured independently: no shared observation snapshot or cross-source identity join."
        } else {
            "No observation join."
        }
    );
    let root = json!({"format":FORMAT,"mode":"export","generation":generation,
        "native":{"workspace":read.deployment.namespace,"incarnation":read.deployment.incarnation,
                  "read_cut":cut,"cut_kind":"selected-native-sha256"},
        "freshness":{"captured_at":read.captured_at,"stale_after_seconds":null},
        "coverage":{"native":"partial","archive":if archived {"partial"} else {"unknown"},"observed":if combined {"partial"} else {"unknown"},"archive_watermark":null,
                    "observed_watermark":null,"note":note},
        "observation":observation_cut,
        "archives":manifests.iter().map(|(_, r)| r).collect::<Vec<_>>(),"indexes":{"asset":asset_ranges,"run":run_ranges,"observed":observed_ranges}});
    publish(
        Path::new(destination),
        &generation,
        &pages,
        &manifests,
        &root,
    )?;
    Ok(Success {
        data: json!({"generation":generation,"native":root["native"],"observation":root["observation"],
            "coverage":root["coverage"]}),
        outcomes: command::no_domain_outcomes(),
    })
}

type Pages = Vec<(PageKind, Vec<u8>, Value)>;

fn seal(pages: &mut Pages, generation: &str, kind: PageKind, data: Value) -> Result<Value, Error> {
    let (bytes, reference) = catalog::encode_page(generation, kind, data)?;
    pages.push((kind, bytes, reference.clone()));
    Ok(reference)
}

fn ranges(
    pages: &mut Pages,
    generation: &str,
    kind: PageKind,
    rows: Vec<Value>,
) -> Result<Vec<Value>, Error> {
    let Some(first) = rows.first().map(|row| row["id"].clone()) else {
        return Ok(Vec::new());
    };
    let last = rows.last().expect("nonempty")["id"].clone();
    let reference = seal(pages, generation, kind, Value::Array(rows))?;
    Ok(vec![json!({"first":first,"last":last,"ref":reference})])
}

fn create_file(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|_| IO)?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|_| IO)
}

fn sync_dir(path: &Path) -> Result<(), Error> {
    File::open(path).and_then(|f| f.sync_all()).map_err(|_| IO)
}

fn publish(
    destination: &Path,
    generation: &str,
    pages: &Pages,
    manifests: &[(Vec<u8>, Value)],
    root: &Value,
) -> Result<(), Error> {
    // Destination must be an existing trusted dedicated directory. No writers
    // outside the exporter may modify paths served by the static host.
    if !fs::symlink_metadata(destination).map_err(|_| IO)?.is_dir() {
        return Err(IO);
    }
    let dir = destination.join("generations");
    match fs::create_dir(&dir) {
        Ok(()) => (),
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(&dir).map_err(|_| IO)?.is_dir() => {}
        Err(_) => return Err(IO),
    }
    let generation_dir = dir.join(generation);
    fs::create_dir(&generation_dir).map_err(|_| IO)?;
    let page_dir = generation_dir.join("pages");
    fs::create_dir(&page_dir).map_err(|_| IO)?;
    for (kind, bytes, reference) in pages {
        let path = destination.join(catalog::member_path(
            generation,
            MemberKind::Page,
            reference,
        )?);
        create_file(&path, bytes)?;
        catalog::read_page(
            File::open(path).map_err(|_| IO)?,
            generation,
            *kind,
            reference,
        )?;
    }
    if !manifests.is_empty() {
        let directory = generation_dir.join("manifests");
        fs::create_dir(&directory).map_err(|_| IO)?;
        for (bytes, reference) in manifests {
            let relative =
                catalog::member_path(generation, MemberKind::ArchiveManifest, reference)?;
            let path = destination.join(relative);
            create_file(&path, bytes)?;
            let staged =
                flow_inspect::header::read_bounded(File::open(path).map_err(|_| IO)?, bytes.len())?;
            if staged != *bytes {
                return Err(IO);
            }
        }
        sync_dir(&directory)?;
    }
    for (name, bytes) in [
        (
            "index.html",
            include_bytes!("../../../../web/catalog/index.html").as_slice(),
        ),
        (
            "catalog.js",
            include_bytes!("../../../../web/catalog/catalog.js"),
        ),
        (
            "source.js",
            include_bytes!("../../../../web/catalog/source.js"),
        ),
        (
            "catalog.css",
            include_bytes!("../../../../web/catalog/catalog.css"),
        ),
    ] {
        let path = destination.join(name);
        if path.exists() {
            // Do not replace the deployed reader in an existing view.
            let metadata = fs::symlink_metadata(&path).map_err(|_| IO)?;
            if !metadata.is_file()
                || metadata.len() != bytes.len() as u64
                || fs::read(path).map_err(|_| IO)? != bytes
            {
                return Err(IO);
            }
        } else {
            create_file(&path, bytes)?;
        }
    }
    for path in [&page_dir, &generation_dir, &dir, destination] {
        sync_dir(path)?;
    }
    let bytes = serde_json::to_vec(root).map_err(|_| IO)?;
    let temp = generation_dir.join("root.tmp");
    create_file(&temp, &bytes)?;
    fs::rename(temp, destination.join("catalog-v1.json")).map_err(|_| IO)?;
    sync_dir(destination)
}
