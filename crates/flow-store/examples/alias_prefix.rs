//! Test controller: persist an exact ordinary registration prefix, then exit.
//! Public alias authoring must resume it without a new operation framework.
use flow_model::{Error, json, profile};
use flow_store::{Snapshot, Store};
use serde_json::json as object;
use std::{fs, path::Path};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 6 && !(args.len() == 7 && args[6] == "external") {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let profile = profile::parse(&fs::read(&args[2]).map_err(|_| Error("READ_FAILED"))?, true)?;
    let input = json::parse(
        &fs::read(&args[3]).map_err(|_| Error("READ_FAILED"))?,
        profile.limits,
    )?;
    let count = args[5]
        .parse::<usize>()
        .ok()
        .filter(|n| *n <= 4)
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    let snapshot = Snapshot::open(Path::new(&args[1]), &profile)?;
    let proposal = if args.len() == 7 {
        snapshot.external_asset_proposal(&args[4], &input)?
    } else {
        snapshot.virtual_alias_proposal(&args[4], &input)?
    };
    let mut receipts = Vec::new();
    for (id, record) in proposal.members().take(count) {
        let mut store = Store::open(Path::new(&args[1]), &profile)?;
        let owner = store.stamp();
        if owner.incarnation != proposal.incarnation() {
            return Err(Error("ALIAS_SCOPE_CHANGED"));
        }
        receipts.push(store.register_asset_record(&owner, id, record)?);
    }
    println!(
        "{}",
        object!({"scope":if args.len()==7 {"ORDINARY_EXTERNAL_REGISTRATION_PREFIX"}else{"ORDINARY_ALIAS_REGISTRATION_PREFIX"},"members_committed":count,"receipts":receipts,"managed_work_started":false})
    );
    Ok(())
}
