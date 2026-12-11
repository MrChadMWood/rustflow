//! Explicit development local replay; no polling, task launch or provider access.
use super::Success;
use super::observation_indexed::{Operation, registration};
use flow_model::{Error, command, json, observation::Registration};
use std::{ffi::OsString, fs::File, io::Read, path::PathBuf};

pub fn execute(args: &[OsString]) -> Result<Success, Error> {
    let action = args
        .first()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    let mut options = std::collections::BTreeMap::new();
    let mut candidate = false;
    let mut it = args.iter().skip(1);
    while let Some(flag) = it.next() {
        let flag = flag.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
        if flag == "--candidate-profile" && !candidate {
            candidate = true;
            continue;
        }
        if ![
            "--workspace",
            "--profile",
            "--intent",
            "--directory",
            "--registration",
            "--source-intent",
            "--cursor",
            "--index",
            "--limit",
            "--left",
            "--right",
            "--catalog",
            "--sources",
        ]
        .contains(&flag)
            || options.contains_key(flag)
        {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        options.insert(flag, it.next().ok_or(Error("INVALID_ARGUMENTS"))?);
    }
    let get = |name: &str| -> Result<&str, Error> {
        options
            .get(name)
            .and_then(|s| s.to_str())
            .ok_or(Error("INVALID_ARGUMENTS"))
    };
    let profile = flow_inspect::profile::load(
        File::open(get("--profile")?).map_err(|_| Error("READ_FAILED"))?,
        candidate,
    )?;
    let path = PathBuf::from(get("--workspace")?);
    let data = if action == "init-indexed-development" {
        if !candidate {
            return Err(Error("CANDIDATE_PROFILE_REQUIRED"));
        }
        Operation::Init(get("--intent")?).run(&path, &profile)?
    } else if action == "indexed-inspect" {
        Operation::Inspect(get("--catalog")?).run(&path, &profile)?
    } else if action == "indexed-lineage-snapshot" {
        Operation::Lineage(get("--catalog")?, get("--source-intent")?).run(&path, &profile)?
    } else if action == "init-development" {
        if !candidate {
            return Err(Error("CANDIDATE_PROFILE_REQUIRED"));
        }
        flow_store::Initializer::prepare_observation_development(&path, get("--intent")?, &profile)?
            .finish()?
    } else if action == "inspect" {
        flow_store::Snapshot::open(&path, &profile)?
            .observation_inspect(options.get("--cursor").and_then(|s| s.to_str()))?
    } else if action == "intent" {
        Operation::Intent(get("--intent")?).run(&path, &profile)?
    } else if action == "compare" {
        flow_store::Snapshot::open(&path, &profile)?
            .observation_compare(get("--left")?, get("--right")?)?
    } else if action == "indexed-register" {
        let mut bytes = Vec::new();
        File::open(get("--registration")?)
            .map_err(|_| Error("READ_FAILED"))?
            .take(4097)
            .read_to_end(&mut bytes)
            .map_err(|_| Error("READ_FAILED"))?;
        let registration = registration(&bytes, &profile)?;
        Operation::Register(
            get("--intent")?,
            &PathBuf::from(get("--directory")?),
            &registration,
        )
        .run(&path, &profile)?
    } else if action == "indexed-catalog" {
        get("--directory")?;
        let sources = get("--sources")?
            .split(',')
            .map(serde_json::Value::from)
            .collect::<Vec<_>>();
        Operation::Catalog(get("--intent")?, &sources).run(&path, &profile)?
    } else if action == "indexed-step" {
        Operation::Step(
            get("--intent")?,
            get("--catalog")?,
            &PathBuf::from(get("--directory")?),
        )
        .run(&path, &profile)?
    } else {
        let mut store = flow_store::Store::open(&path, &profile)?;
        let intent = get("--intent")?;
        let directory = PathBuf::from(get("--directory")?);
        match action {
            "register" => {
                let mut bytes = Vec::new();
                File::open(get("--registration")?)
                    .map_err(|_| Error("READ_FAILED"))?
                    .take(4097)
                    .read_to_end(&mut bytes)
                    .map_err(|_| Error("READ_FAILED"))?;
                if bytes.len() > 4096 {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let registration =
                    Registration::parse(&json::parse(&bytes, profile.limits)?, profile.limits)?;
                flow_runtime::observation::register(&mut store, intent, &directory, &registration)?
            }
            "list" => flow_runtime::observation::discover(
                &mut store,
                intent,
                get("--source-intent")?,
                &directory,
                get("--limit")?
                    .parse()
                    .map_err(|_| Error("INVALID_ARGUMENTS"))?,
                options.get("--cursor").and_then(|s| s.to_str()),
            )?,
            "replay" => flow_runtime::observation::replay(
                &mut store,
                intent,
                get("--cursor")?,
                get("--index")?
                    .parse()
                    .map_err(|_| Error("INVALID_ARGUMENTS"))?,
                &directory,
            )?,
            _ => return Err(Error("INVALID_ARGUMENTS")),
        }
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}
