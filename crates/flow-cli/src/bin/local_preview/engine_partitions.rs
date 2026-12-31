//! The partition selection of a run command (R32-M4-01): `--partition
//! [DOMAIN=]KEY` (repeatable), `--partitions [DOMAIN=]FIRST..LAST` or
//! `--partitions [DOMAIN=]all`, and `--dry-run`, which shows the port
//! slices the run would have ([`flow_engine::Engine::plan_slices`]) and
//! writes nothing. `--asset KEY` (repeatable) restricts a fresh run to the
//! tasks that materialize those assets and what they need (the run
//! context's `select`, [`flow_engine::link::select`]).
//!
//! The selection becomes the run context's `partitions` field, so it is
//! part of the run's identity. `DOMAIN` may be left out when the plan's
//! partitioned assets are bound to one domain.

use std::collections::BTreeMap;
use std::ffi::OsString;

use flow_engine::partition::PlanPartitions;
use serde_json::{Value, json};

use super::{Error, Result};

/// The partition flags of one command line, as given.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Selection {
    /// `(domain, key)` of each `--partition`, in order.
    keys: Vec<(Option<String>, String)>,
    /// `(domain, range or "all")` of each `--partitions`.
    spans: Vec<(Option<String>, Span)>,
    /// Each `--asset`, in order.
    assets: Vec<String>,
    /// `--dry-run`.
    pub dry_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Span {
    All,
    Range(String, String),
}

impl Selection {
    /// Remove the partition flags from `args`, which keeps every other
    /// argument in order. A flag without a value is a usage error.
    pub fn take(args: Vec<OsString>) -> Result<(Self, Vec<OsString>)> {
        let mut selection = Self::default();
        let mut rest = Vec::with_capacity(args.len());
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.to_str() {
                Some("--dry-run") => {
                    if selection.dry_run {
                        return Err(Error::Usage);
                    }
                    selection.dry_run = true;
                }
                Some("--asset") => {
                    let value = args
                        .next()
                        .and_then(|value| value.into_string().ok())
                        .filter(|value| !value.is_empty())
                        .ok_or(Error::Usage)?;
                    if selection.assets.contains(&value) {
                        return Err(Error::Usage);
                    }
                    selection.assets.push(value);
                }
                Some(flag @ ("--partition" | "--partitions")) => {
                    let value = args
                        .next()
                        .and_then(|value| value.into_string().ok())
                        .filter(|value| !value.is_empty())
                        .ok_or(Error::Usage)?;
                    let (domain, rest) = split_domain(&value)?;
                    if flag == "--partition" {
                        selection.keys.push((domain, rest.to_owned()));
                    } else {
                        let span = if rest == "all" {
                            Span::All
                        } else {
                            let (first, last) = rest.split_once("..").ok_or_else(|| {
                                usage(format!("--partitions {value}: name FIRST..LAST or all"))
                            })?;
                            if first.is_empty() || last.is_empty() {
                                return Err(usage(format!(
                                    "--partitions {value}: name FIRST..LAST or all"
                                )));
                            }
                            Span::Range(first.to_owned(), last.to_owned())
                        };
                        selection.spans.push((domain, span));
                    }
                }
                _ => rest.push(arg),
            }
        }
        Ok((selection, rest))
    }

    /// Whether no partition and no asset was named.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.spans.is_empty() && self.assets.is_empty()
    }

    /// The `--asset` keys, in order.
    pub fn assets(&self) -> &[String] {
        &self.assets
    }

    /// The run context's `partitions` value for a plan with `partitions`,
    /// or `None` when no partition was named. A domain left out is the
    /// one the plan's assets are bound to; naming partitions of a plan
    /// without partitioned assets, of a domain the plan does not use, or
    /// keys and a range of one domain is refused.
    pub fn context(&self, partitions: Option<&PlanPartitions>) -> Result<Option<Value>> {
        if self.keys.is_empty() && self.spans.is_empty() {
            return Ok(None);
        }
        let Some(partitions) = partitions.filter(|found| !found.assets.is_empty()) else {
            return Err(usage(
                "--partition and --partitions name partitions of a plan with partitioned \
                 assets; this plan has none"
                    .to_owned(),
            ));
        };
        let bound: std::collections::BTreeSet<&str> = partitions
            .assets
            .values()
            .map(|binding| binding.domain.as_str())
            .collect();
        let domain_of = |given: &Option<String>| -> Result<String> {
            match given {
                Some(domain) if partitions.domains.contains_key(domain) => Ok(domain.clone()),
                Some(domain) => Err(usage(format!(
                    "the plan uses no partition domain {domain}; it uses {}",
                    list(partitions.domains.keys().map(String::as_str))
                ))),
                None if bound.len() == 1 => Ok((*bound.first().expect("one")).to_owned()),
                None => Err(usage(format!(
                    "this plan's assets are bound to several partition domains ({}); \
                     name one as DOMAIN=KEY",
                    list(bound.iter().copied())
                ))),
            }
        };
        let mut chosen: BTreeMap<String, Value> = BTreeMap::new();
        let mut keys: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (domain, key) in &self.keys {
            keys.entry(domain_of(domain)?)
                .or_default()
                .push(key.clone());
        }
        for (domain, span) in &self.spans {
            let domain = domain_of(domain)?;
            if keys.contains_key(&domain) || chosen.contains_key(&domain) {
                return Err(usage(format!(
                    "partition domain {domain} is named more than once; name keys \
                     (--partition) or one range (--partitions)"
                )));
            }
            chosen.insert(
                domain,
                match span {
                    Span::All => json!("all"),
                    Span::Range(first, last) => json!({"range": [first, last]}),
                },
            );
        }
        for (domain, mut named) in keys {
            named.sort();
            named.dedup();
            chosen.insert(domain, json!({"keys": named}));
        }
        Ok(Some(Value::Object(chosen.into_iter().collect())))
    }
}

/// The JSON a `--dry-run` reports: each partitioned task's port slices
/// (`tasks`), the asset keys each task that would run records (`assets`:
/// a subsettable producer narrowed to the selected keys, any other
/// producer all of its assets) and, with an `--asset` selection, the tasks
/// it skips (`not_selected`). `plan` and `request` were checked by
/// [`flow_engine::Engine::plan_slices`].
pub fn dry_run_json(
    plan: &flow_engine::PlanSpec,
    request: &flow_engine::RunRequest,
    slices: &BTreeMap<String, flow_engine::partition::TaskSlices>,
) -> Value {
    let select = request.selected().ok().flatten();
    let decided = select
        .as_ref()
        .and_then(|select| flow_engine::link::select(plan, select).ok())
        .unwrap_or_default();
    let skipped: Vec<&str> = decided
        .iter()
        .filter(|task| task.action == flow_engine::link::Action::Skip)
        .map(|task| task.task.as_str())
        .collect();
    let narrowed = select
        .as_ref()
        .map(|select| flow_engine::link::narrowed(plan, select))
        .unwrap_or_default();
    let assets: serde_json::Map<String, Value> = plan
        .assets
        .iter()
        .filter(|(task, declared)| {
            !declared.outputs.is_empty() && !skipped.contains(&task.as_str())
        })
        .map(|(task, declared)| {
            let keys: Vec<&String> = match narrowed.get(task) {
                Some(keys) => keys.iter().collect(),
                None => declared.outputs.keys().collect(),
            };
            (task.clone(), json!(keys))
        })
        .collect();
    let mut report = json!({
        "version": 1,
        "dry_run": true,
        "tasks": slices
            .iter()
            .map(|(task, slices)| (task.clone(), super::slices_json(slices)))
            .collect::<serde_json::Map<_, _>>(),
        "assets": assets,
    });
    if select.is_some() {
        report["not_selected"] = json!(skipped);
    }
    report
}

/// `request` with the selection of `selection` added to its run context
/// (beside, for example, a flow's `params`): the partitions, and the
/// `--asset` keys as `select.assets`; unchanged without either.
pub fn with_selection(
    request: flow_engine::RunRequest,
    partitions: Option<&PlanPartitions>,
    selection: &Selection,
) -> Result<flow_engine::RunRequest> {
    let chosen = selection.context(partitions)?;
    if chosen.is_none() && selection.assets.is_empty() {
        return Ok(request);
    }
    let mut context = request
        .context
        .as_deref()
        .and_then(|context| serde_json::from_str::<Value>(context).ok())
        .unwrap_or_else(|| json!({}));
    if let Some(chosen) = chosen {
        context[flow_engine::partition::CONTEXT_FIELD] = chosen;
    }
    if !selection.assets.is_empty() {
        context[flow_engine::link::SELECT] = json!({"assets": selection.assets});
    }
    let context = flow_engine::context_document(&context)
        .map_err(|found| Error::Engine(format!("{}: {}", found.code, found.message)))?;
    Ok(flow_engine::RunRequest {
        deadline_at_ms: request.deadline_at_ms,
        max_running: request.max_running,
        ..flow_engine::RunRequest::with_context(request.run, context)
    })
}

fn split_domain(value: &str) -> Result<(Option<String>, &str)> {
    match value.split_once('=') {
        Some((domain, rest)) if !domain.is_empty() && !rest.is_empty() => {
            Ok((Some(domain.to_owned()), rest))
        }
        Some(_) => Err(usage(format!("{value}: name DOMAIN=KEY or KEY"))),
        None => Ok((None, value)),
    }
}

fn list<'a>(names: impl Iterator<Item = &'a str>) -> String {
    names.collect::<Vec<_>>().join(", ")
}

fn usage(message: String) -> Error {
    Error::Engine(format!("PARTITION_SELECTION_INVALID: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    fn plan(raw: Value) -> PlanPartitions {
        serde_json::from_value(raw).unwrap()
    }

    fn one_domain() -> PlanPartitions {
        plan(json!({
            "domains": {"region": {"kind": "static", "keys": ["eu", "us"]}},
            "assets": {"sales:regional": {"domain": "region"}},
        }))
    }

    #[test]
    fn take_keeps_other_arguments_in_order() {
        let (selection, rest) = Selection::take(args(&[
            "--db",
            "x",
            "--partition",
            "us",
            "--dry-run",
            "--partition",
            "eu",
            "--slots",
            "0",
        ]))
        .unwrap();
        assert!(selection.dry_run);
        assert_eq!(rest, args(&["--db", "x", "--slots", "0"]));
        assert_eq!(
            selection.context(Some(&one_domain())).unwrap(),
            Some(json!({"region": {"keys": ["eu", "us"]}}))
        );
    }

    #[test]
    fn assets_select_beside_the_partitions() {
        let (selection, rest) = Selection::take(args(&[
            "--asset",
            "sales:regional",
            "--partition",
            "eu",
            "--slots",
            "0",
        ]))
        .unwrap();
        assert_eq!(rest, args(&["--slots", "0"]));
        assert_eq!(selection.assets(), ["sales:regional"]);
        let request = with_selection(
            flow_engine::RunRequest::with_context(None, "{}".into()),
            Some(&one_domain()),
            &selection,
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(request.context.as_deref().unwrap()).unwrap(),
            json!({
                "partitions": {"region": {"keys": ["eu"]}},
                "select": {"assets": ["sales:regional"]},
            })
        );
        let (assets_only, _) = Selection::take(args(&["--asset", "a:b"])).unwrap();
        assert!(!assets_only.is_empty());
        assert_eq!(assets_only.context(None).unwrap(), None);
        assert!(matches!(
            Selection::take(args(&["--asset", "a:b", "--asset", "a:b"])),
            Err(Error::Usage)
        ));
    }

    #[test]
    fn ranges_all_and_named_domains() {
        let (selection, _) = Selection::take(args(&["--partitions", "region=eu..us"])).unwrap();
        assert_eq!(
            selection.context(Some(&one_domain())).unwrap(),
            Some(json!({"region": {"range": ["eu", "us"]}}))
        );
        let (selection, _) = Selection::take(args(&["--partitions", "all"])).unwrap();
        assert_eq!(
            selection.context(Some(&one_domain())).unwrap(),
            Some(json!({"region": "all"}))
        );
        let (selection, _) = Selection::take(args(&[])).unwrap();
        assert_eq!(selection.context(None).unwrap(), None);
    }

    #[test]
    fn refusals_name_the_fix() {
        for (given, needle) in [
            (vec!["--partitions", "eu"], "FIRST..LAST"),
            (vec!["--partition", "nope=eu"], "uses region"),
            (
                vec!["--partition", "eu", "--partitions", "all"],
                "more than once",
            ),
            (vec!["--partition", "=eu"], "DOMAIN=KEY"),
        ] {
            let error = Selection::take(args(&given))
                .and_then(|(selection, _)| selection.context(Some(&one_domain())));
            match error {
                Err(Error::Engine(message)) => assert!(message.contains(needle), "{message}"),
                other => panic!("{given:?}: {other:?}"),
            }
        }
        assert!(matches!(
            Selection::take(args(&["--partition"])),
            Err(Error::Usage)
        ));
        assert!(matches!(
            Selection::take(args(&["--dry-run", "--dry-run"])),
            Err(Error::Usage)
        ));
        let several = plan(json!({
            "domains": {
                "region": {"kind": "static", "keys": ["eu"]},
                "customers": {"kind": "dynamic"},
            },
            "assets": {
                "a:one": {"domain": "region"},
                "a:two": {"domain": "customers"},
            },
        }));
        let (selection, _) = Selection::take(args(&["--partition", "eu"])).unwrap();
        match selection.context(Some(&several)) {
            Err(Error::Engine(message)) => {
                assert!(message.contains("customers, region"), "{message}")
            }
            other => panic!("{other:?}"),
        }
        match selection.context(None) {
            Err(Error::Engine(message)) => assert!(message.contains("has none"), "{message}"),
            other => panic!("{other:?}"),
        }
    }
}
