//! Source-free operator commands for the fixed owned placement route.

use super::super::{Error, Result, SocketEndpoint, write_response};
use flow_model::native_task::valid_key;
use flow_store_postgres::{ActiveTasks, DomainGrant, PostgresTasks};
use std::{collections::BTreeMap, ffi::OsString};

pub(in crate::runner) struct Command {
    domain: String,
    mutation: Option<Mutation>,
}

struct Mutation {
    incarnation: String,
    revision: i64,
    generation: i64,
    replacement: Option<Replacement>,
    active: ActiveTasks,
}

enum Replacement {
    Registered(String),
    FreshSlot(String),
}

impl Command {
    pub(in crate::runner) fn parse(args: impl Iterator<Item = OsString>) -> Result<Self> {
        let mut values = args
            .map(|arg| arg.into_string().map_err(|_| Error::Usage))
            .collect::<Result<Vec<_>>>()?;
        // `--retain-active` is accepted only on handoff, immediately before
        // the backend selector. It never relaxes drain-first.
        let retain = matches!(
            values.as_slice(),
            [op, .., flag, _]
                if matches!(op.as_str(), "handoff" | "handoff-fresh") && flag == "--retain-active"
        );
        let active = if retain {
            values.remove(values.len() - 2);
            ActiveTasks::Retain
        } else {
            ActiveTasks::Settle
        };
        let (domain, mut mutation) = match values.as_slice() {
            [op, domain, backend] if op == "inspect" && backend == "--postgres" => (domain, None),
            [op, domain, token, backend] if op == "drain" && backend == "--postgres" => {
                (domain, Some(Mutation::parse(domain, token, None)?))
            }
            [op, domain, token, worker, backend]
                if op == "handoff" && backend == "--postgres" && valid_key(worker) =>
            {
                (
                    domain,
                    Some(Mutation::parse(
                        domain,
                        token,
                        Some(Replacement::Registered(worker.clone())),
                    )?),
                )
            }
            [op, domain, token, slot, backend]
                if op == "handoff-fresh" && backend == "--postgres" && valid_key(slot) =>
            {
                (
                    domain,
                    Some(Mutation::parse(
                        domain,
                        token,
                        Some(Replacement::FreshSlot(slot.clone())),
                    )?),
                )
            }
            _ => return Err(Error::Usage),
        };
        if !valid_key(domain) {
            return Err(Error::Usage);
        }
        if let Some(mutation) = &mut mutation {
            mutation.active = active;
        }
        Ok(Self {
            domain: domain.clone(),
            mutation,
        })
    }

    pub(in crate::runner) fn execute(self) -> Result<u8> {
        let endpoint = SocketEndpoint::from_env()?;
        let (deployment, active, mut placement) =
            PostgresTasks::inspect_local_preview_owned(&mut endpoint.connect(true)?)
                .map_err(|_| Error::DomainConflict)?;
        let mut domain = placement
            .domains
            .remove(&self.domain)
            .ok_or(Error::DomainConflict)?;
        if let Some(mutation) = self.mutation {
            if !active
                || mutation.incarnation != deployment.incarnation
                || mutation.revision != placement.revision
            {
                return Err(Error::DomainConflict);
            }
            let grant = DomainGrant {
                domain: &self.domain,
                placement_revision: mutation.revision,
                generation: mutation.generation,
            };
            let mut writer = endpoint.open_worker(&deployment)?;
            let conflict = |_| Error::DomainConflict;
            domain.state = match mutation.replacement {
                Some(Replacement::Registered(replacement)) => writer
                    .handoff_owned_domain(grant, &replacement, mutation.active)
                    .map_err(conflict)?,
                Some(Replacement::FreshSlot(slot)) => {
                    let (revision, state) = writer
                        .handoff_owned_domain_fresh(grant, &slot, mutation.active)
                        .map_err(conflict)?;
                    placement.revision = revision;
                    placement
                        .workers
                        .insert(slot, state.owner.clone().ok_or(Error::Native)?);
                    state
                }
                None => writer.drain_owned_domain(grant).map_err(conflict)?,
            };
        }
        let candidates: BTreeMap<_, _> = domain
            .state
            .eligible_slots
            .iter()
            .filter_map(|slot| placement.workers.get(slot).map(|worker| (slot, worker)))
            .collect();
        let token = active.then(|| {
            format!(
                "{}/{}/{}/{}",
                deployment.incarnation, placement.revision, self.domain, domain.state.generation,
            )
        });
        write_response(&serde_json::json!({
            "version": 1,
            "domain": self.domain,
            "deployment": deployment,
            "active": active,
            "placement_revision": placement.revision,
            "members": domain.members,
            "initial_slot": domain.initial_slot,
            "owner": domain.state.owner,
            "generation": domain.state.generation,
            "draining": domain.state.draining,
            "eligible_slots": domain.state.eligible_slots,
            "eligible_registered_workers": candidates,
            "token": token
        }))?;
        Ok(0)
    }
}

impl Mutation {
    fn parse(domain: &str, token: &str, replacement: Option<Replacement>) -> Result<Self> {
        let fields: Vec<_> = token.split('/').collect();
        let [incarnation, revision, retained_domain, generation] = fields.as_slice() else {
            return Err(Error::PlacementConfig);
        };
        if !valid_key(incarnation) || *retained_domain != domain {
            return Err(Error::DomainConflict);
        }
        let positive = |value: &str| {
            value
                .parse::<i64>()
                .ok()
                .filter(|number| *number > 0 && number.to_string() == value)
                .ok_or(Error::PlacementConfig)
        };
        Ok(Self {
            incarnation: (*incarnation).into(),
            revision: positive(revision)?,
            generation: positive(generation)?,
            replacement,
            active: ActiveTasks::Settle,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Command> {
        Command::parse(args.iter().map(OsString::from))
    }

    fn active(args: &[&str]) -> Option<ActiveTasks> {
        parse(args).ok()?.mutation.map(|mutation| mutation.active)
    }

    #[test]
    fn retain_active_is_an_explicit_handoff_only_option() {
        let token = "inc/1/pipeline/1";
        assert_eq!(
            active(&["handoff", "pipeline", token, "worker", "--postgres"]),
            Some(ActiveTasks::Settle)
        );
        assert_eq!(
            active(&[
                "handoff",
                "pipeline",
                token,
                "worker",
                "--retain-active",
                "--postgres"
            ]),
            Some(ActiveTasks::Retain)
        );
        assert_eq!(
            active(&[
                "handoff-fresh",
                "pipeline",
                token,
                "slot",
                "--retain-active",
                "--postgres"
            ]),
            Some(ActiveTasks::Retain)
        );
        for refused in [
            &["drain", "pipeline", token, "--retain-active", "--postgres"][..],
            &["inspect", "pipeline", "--retain-active", "--postgres"],
            &[
                "handoff",
                "pipeline",
                token,
                "--retain-active",
                "worker",
                "--postgres",
            ],
            &[
                "handoff",
                "pipeline",
                token,
                "worker",
                "--postgres",
                "--retain-active",
            ],
            &[
                "handoff",
                "pipeline",
                token,
                "worker",
                "--retain-active",
                "--retain-active",
                "--postgres",
            ],
        ] {
            assert!(matches!(parse(refused), Err(Error::Usage)), "{refused:?}");
        }
    }
}
