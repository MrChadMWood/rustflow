//! Explicit development local replay; no polling, task launch or provider access.
use super::Success;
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
        flow_store::Initializer::prepare_indexed_observation_development(
            &path,
            get("--intent")?,
            &profile,
        )?
        .finish()?
    } else if action == "indexed-inspect" {
        flow_store::Snapshot::open(&path, &profile)?.indexed_inspect(get("--catalog")?)?
    } else if action == "indexed-lineage-snapshot" {
        flow_store::Snapshot::open(&path, &profile)?
            .indexed_lineage_snapshot(get("--catalog")?, get("--source-intent")?)?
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
        flow_store::Snapshot::open(&path, &profile)?.observation_intent(get("--intent")?)?
    } else if action == "compare" {
        flow_store::Snapshot::open(&path, &profile)?
            .observation_compare(get("--left")?, get("--right")?)?
    } else {
        let mut store = flow_store::Store::open(&path, &profile)?;
        let intent = get("--intent")?;
        let directory = PathBuf::from(get("--directory")?);
        match action {
            "indexed-register" => {
                let mut bytes = Vec::new();
                File::open(get("--registration")?)
                    .map_err(|_| Error("READ_FAILED"))?
                    .take(4097)
                    .read_to_end(&mut bytes)
                    .map_err(|_| Error("READ_FAILED"))?;
                if bytes.len() > 4096 {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let r = flow_model::observation::indexed::Registration::parse(
                    &json::parse(&bytes, profile.limits)?,
                    profile.limits,
                )?;
                flow_runtime::observation::indexed::register(&mut store, intent, &directory, &r)?
            }
            "indexed-catalog" => {
                let sources = get("--sources")?
                    .split(',')
                    .map(serde_json::Value::from)
                    .collect::<Vec<_>>();
                flow_runtime::observation::indexed::catalog(&mut store, intent, &sources)?
            }
            "indexed-step" => flow_runtime::observation::indexed::step(
                &mut store,
                intent,
                get("--catalog")?,
                &directory,
            )?,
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
