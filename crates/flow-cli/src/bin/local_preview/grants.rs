//! A PostgreSQL deployment's group roles: `<prefix>_read` and
//! `<prefix>_runtime` (`flow_store_postgres::v2::roles`).
//!
//! Opt in with `"roles": true` in a backend profile (a project target's
//! `roles: true`). Then the commands that run as the schema owner keep the
//! roles: `deploy init` and `restore activate` create the missing ones and
//! grant them. `deploy grants [--apply] [--role-prefix P]` prints that SQL,
//! or, as the owner, applies it; it is how an existing deployment opts in.
//! `deploy check` and `project plan` report roles that are missing or out of
//! date. Nothing else touches grants, and nothing ever drops a role, creates
//! a login, sets a password or grants membership.
//!
//! Without the setting nothing here runs. On SQLite the setting is ignored
//! with a warning.

use super::{Backend, Error, Profile, Result, engine_error, refused, store_error, write_response};
use flow_engine::Engine;
use flow_store_postgres::v2::PostgresStore;
use flow_store_postgres::v2::roles::{self, Names, RoleState};
use serde_json::{Value, json};
use std::io::Write;
use std::sync::OnceLock;

/// The role names of the profile this process loaded, for the hint of a
/// permission refusal (one profile per command).
static HINT: OnceLock<Names> = OnceLock::new();

/// The roles the profile's setting names, or the default prefix (the
/// schema). `None` on SQLite.
pub(super) fn names(profile: &Profile, prefix: Option<&str>) -> Result<Option<(String, Names)>> {
    let Backend::Postgres { schema, .. } = &profile.backend else {
        return Ok(None);
    };
    let prefix = prefix.or(profile.role_prefix.as_deref()).unwrap_or(schema);
    let names = Names::new(prefix).ok_or_else(|| {
        refused(
            "DEPLOY_ROLES",
            format!(
                "the role prefix {prefix} is not a lower-case identifier of at most {} bytes \
                 outside pg_; set role_prefix (a project target's role-prefix)",
                roles::MAX_PREFIX
            ),
        )
    })?;
    Ok(Some((schema.clone(), names)))
}

/// Remember the profile's role names for [`permission`].
pub(super) fn remember(profile: &Profile) {
    if let Ok(Some((_, names))) = names(profile, None) {
        let _ = HINT.set(names);
    }
}

/// SQLSTATE 42501 as a named refusal: what was refused, and which role a
/// login needs.
pub(super) fn permission(message: &str) -> Error {
    let roles = match HINT.get() {
        Some(names) => format!(
            "a login that runs work needs the deployment's {} role and one that only reads \
             {}",
            names.runtime, names.read
        ),
        None => "a login that runs work needs the deployment's runtime role".to_owned(),
    };
    refused(
        "DEPLOY_PERMISSION",
        format!(
            "{message}: this login may not do that; {roles} (the schema owner runs \
             `rflow deploy grants --apply`, an administrator grants the role to the login); \
             nothing was written"
        ),
    )
}

fn warn(message: &str) {
    let _ = writeln!(std::io::stderr().lock(), "flow-local: warning: {message}");
}

/// The warning of a SQLite profile that sets roles.
pub(super) fn ignored_on_sqlite() {
    warn(
        "ROLES_IGNORED: group roles are a PostgreSQL setting; this SQLite deployment \
         ignores roles and role_prefix",
    );
}

fn connect(profile: &Profile) -> Result<postgres::Client> {
    let Backend::Postgres { endpoint, .. } = &profile.backend else {
        unreachable!("PostgreSQL only");
    };
    endpoint
        .connect()
        .map_err(|error| refused("DEPLOY_UNREACHABLE", error))
}

fn roles_error(error: roles::Error) -> Error {
    match error {
        roles::Error::NoSchema => refused(
            "DEPLOY_NOT_FOUND",
            "the profile's deployment schema does not exist; run `rflow deploy init`",
        ),
        roles::Error::NotOwner(message) => refused(
            "DEPLOY_NOT_OWNER",
            format!(
                "{message}; apply the grants with the schema owner's credential, or print \
                 them with `rflow deploy grants` for the owner; nothing was written"
            ),
        ),
        other => refused("DEPLOY_STORE", other),
    }
}

fn applied_json(names: &Names, applied: &roles::Applied, schema: &str) -> Value {
    json!({
        "read": names.read,
        "runtime": names.runtime,
        "created": applied.created,
        "granted": applied.granted,
        "not_created": applied.not_created,
        "finished": applied.finished(),
        "sql": (!applied.finished()).then(|| roles::script(schema, names)),
    })
}

fn unfinished(names: &Names, applied: &roles::Applied, schema: &str) {
    warn(&format!(
        "ROLES_UNFINISHED: this login may not create roles (it lacks CREATEROLE), so {} \
         {} not created and not granted; someone who may create roles runs the SQL below, \
         then the schema owner runs `rflow deploy grants --apply`:\n{}",
        applied.not_created.join(" and "),
        if applied.not_created.len() == 1 {
            "was"
        } else {
            "were"
        },
        roles::script(schema, names)
    ));
}

/// The owner commands' step (`deploy init`, `restore activate`): with the
/// setting on, create the missing roles and grant them. Never fails the
/// command: an unfinished or failed step is reported, with the SQL.
pub(super) fn maintain(profile: &Profile) -> Option<Value> {
    if !profile.roles {
        return None;
    }
    let (schema, names) = match names(profile, None) {
        Ok(Some(found)) => found,
        Ok(None) => return None,
        Err(Error::Engine(message)) => return Some(json!({"finished": false, "error": message})),
        Err(_) => return Some(json!({"finished": false})),
    };
    let result = connect(profile)
        .and_then(|mut client| roles::apply(&mut client, &schema, &names).map_err(roles_error));
    Some(match result {
        Ok(applied) => {
            if !applied.finished() {
                unfinished(&names, &applied, &schema);
            }
            applied_json(&names, &applied, &schema)
        }
        Err(error) => {
            let message = match error {
                Error::Engine(message) => message,
                _ => "the roles could not be granted".to_owned(),
            };
            warn(&format!(
                "ROLES_UNFINISHED: {message}; the schema owner runs `rflow deploy grants \
                 --apply` (or the SQL below):\n{}",
                roles::script(&schema, &names)
            ));
            json!({
                "read": names.read,
                "runtime": names.runtime,
                "finished": false,
                "error": message,
                "sql": roles::script(&schema, &names),
            })
        }
    })
}

/// `deploy grants [--apply] [--role-prefix P] [--json]`.
pub(super) fn command(
    profile: &Profile,
    apply: bool,
    prefix: Option<&str>,
    json: bool,
) -> Result<u8> {
    let Some((schema, names)) = names(profile, prefix)? else {
        ignored_on_sqlite();
        write_response(&json!({
            "version": 1,
            "deployment": profile.describe(),
            "roles": null,
            "applied": false,
        }))?;
        return Ok(0);
    };
    if !apply {
        let sql = roles::script(&schema, &names);
        if json {
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "read": names.read,
                "runtime": names.runtime,
                "applied": false,
                "sql": sql,
            }))?;
        } else {
            let mut out = std::io::stdout().lock();
            out.write_all(sql.as_bytes())
                .and_then(|()| out.flush())
                .map_err(|_| Error::Contract)?;
        }
        return Ok(0);
    }
    let mut client = connect(profile)?;
    let applied = roles::apply(&mut client, &schema, &names).map_err(roles_error)?;
    if !applied.finished() {
        unfinished(&names, &applied, &schema);
    }
    let mut report = applied_json(&names, &applied, &schema);
    report["version"] = json!(1);
    report["deployment"] = profile.describe();
    report["applied"] = json!(true);
    write_response(&report)?;
    Ok(u8::from(!applied.finished()))
}

fn state_json(state: &RoleState) -> Value {
    json!({
        "name": state.name,
        "exists": state.exists,
        "current": state.current(),
        "missing": state.missing,
        "member": state.member,
        "can_login": state.can_login,
    })
}

/// The `ROLES_MISSING` or `ROLES_OUT_OF_DATE` finding of two roles, or none.
fn stale(states: &[RoleState; 2]) -> Option<Value> {
    let missing: Vec<&str> = states
        .iter()
        .filter(|state| !state.exists)
        .map(|state| state.name.as_str())
        .collect();
    let outdated: Vec<&str> = states
        .iter()
        .filter(|state| state.exists && !state.current())
        .map(|state| state.name.as_str())
        .collect();
    let (code, roles, what) = if !missing.is_empty() {
        ("ROLES_MISSING", missing, "missing")
    } else if !outdated.is_empty() {
        ("ROLES_OUT_OF_DATE", outdated, "out of date")
    } else {
        return None;
    };
    Some(json!({
        "code": code,
        "roles": roles,
        "message": format!(
            "the deployment's group roles are {what}; the schema owner runs \
             `rflow deploy grants --apply` with this target"
        ),
        "command": "rflow deploy grants --apply",
    }))
}

/// `project plan`: with the setting on, a warning for roles that are missing
/// or out of date. Reads catalogs only, so a read-only login plans too.
pub(super) fn plan_warnings(profile: &Profile) -> Result<Vec<Value>> {
    if !profile.roles {
        return Ok(Vec::new());
    }
    let Some((schema, names)) = names(profile, None)? else {
        return Ok(Vec::new());
    };
    let mut client = connect(profile)?;
    match roles::inspect(&mut client, &schema, &names) {
        Ok(states) => Ok(stale(&states).into_iter().collect()),
        // A plan of a deployment that does not exist yet reports that itself.
        Err(roles::Error::NoSchema) => Ok(Vec::new()),
        Err(error) => Err(roles_error(error)),
    }
}

/// `deploy check [--json]`: the login, whether it is the schema owner, and,
/// with the setting on, the roles. Exit 1 when a finding needs the owner.
pub(super) fn check(profile: &Profile) -> Result<u8> {
    let mut findings = Vec::new();
    let Some((schema, names)) = names(profile, None)? else {
        with_profile!(profile, |engine| {
            let _ = engine.deployment();
            Ok(())
        })?;
        if profile.roles {
            ignored_on_sqlite();
            findings.push(json!({
                "code": "ROLES_IGNORED",
                "message": "group roles are a PostgreSQL setting; this SQLite deployment ignores them",
            }));
        }
        write_response(&json!({
            "version": 1,
            "deployment": profile.describe(),
            "findings": findings,
        }))?;
        return Ok(0);
    };
    let mut client = connect(profile)?;
    let credential = roles::credential(&mut client, &schema).map_err(roles_error)?;
    if credential.acts_as_owner || credential.superuser {
        findings.push(json!({
            "code": "OWNER_CREDENTIAL",
            "message": if credential.superuser {
                "workers connect as a superuser"
            } else {
                "workers connect as the schema owner"
            },
            "detail": format!(
                "{} may change or drop the schema and its guards; that matters when the \
                 deployment is shared with other people or machines, or runs task code you \
                 do not fully trust: give workers a login that is a member of {} instead",
                credential.login, names.runtime
            ),
        }));
    }
    let states = roles::inspect(&mut client, &schema, &names).map_err(roles_error)?;
    let mut action = false;
    if profile.roles
        && let Some(finding) = stale(&states)
    {
        action = true;
        findings.push(finding);
    }
    write_response(&json!({
        "version": 1,
        "deployment": profile.describe(),
        "login": credential.login,
        "owner": credential.owner,
        "connects_as_owner": credential.acts_as_owner,
        "superuser": credential.superuser,
        "roles": {
            "maintained": profile.roles,
            "read": state_json(&states[0]),
            "runtime": state_json(&states[1]),
        },
        "findings": findings,
    }))?;
    Ok(u8::from(action))
}
