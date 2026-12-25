//! The deployment's group roles, on PostgreSQL only.
//!
//! A deployment schema can have two `NOLOGIN` group roles beside it, named
//! `<prefix>_read` and `<prefix>_runtime` (the prefix defaults to the schema
//! name):
//!
//! - `<prefix>_read` holds `USAGE` on the schema and `SELECT` on every table;
//! - `<prefix>_runtime` holds the same and `INSERT`, `UPDATE` and `DELETE`.
//!
//! Neither can `TRUNCATE`, change, disable or drop a trigger, or create or
//! drop a table: those stay with the schema owner, so the schema's own guards
//! bind every member. RustFlow never creates a login, sets a password or
//! grants membership; an administrator grants a group role to a login.
//!
//! Every function here runs on the caller's session and only touches the
//! cluster's role catalog and the schema's privileges, never its rows, so
//! the store format is unaffected. Creating a missing role needs
//! `CREATEROLE`; granting needs the schema owner. [`apply`] does what the
//! session may and reports the rest.
//!
//! Later capability roles (task nodes, maintenance, administration) can
//! split `runtime` without renaming `read`.

use postgres::error::SqlState;
use postgres::{Client, GenericClient};

/// The suffix of the read-only group role.
pub const READ: &str = "read";
/// The suffix of the read-write group role.
pub const RUNTIME: &str = "runtime";
/// The longest prefix: a role name is at most 63 bytes, and `_runtime` is 8.
pub const MAX_PREFIX: usize = 63 - 1 - RUNTIME.len();

/// What PostgreSQL accepts unquoted, no longer than [`MAX_PREFIX`], and not
/// in the reserved `pg_` namespace.
pub fn valid_prefix(prefix: &str) -> bool {
    !prefix.is_empty()
        && prefix.len() <= MAX_PREFIX
        && prefix.as_bytes()[0].is_ascii_lowercase()
        && prefix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !prefix.starts_with("pg_")
}

/// The two role names of `prefix`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Names {
    pub read: String,
    pub runtime: String,
}

impl Names {
    /// `None` when the prefix is not a [`valid_prefix`].
    pub fn new(prefix: &str) -> Option<Self> {
        valid_prefix(prefix).then(|| Self {
            read: format!("{prefix}_{READ}"),
            runtime: format!("{prefix}_{RUNTIME}"),
        })
    }

    fn each(&self) -> [(&str, &'static str); 2] {
        [(&self.read, READ), (&self.runtime, RUNTIME)]
    }
}

/// The privileges of one role on every table of the schema.
fn table_privileges(kind: &str) -> &'static [&'static str] {
    if kind == READ {
        &["SELECT"]
    } else {
        &["SELECT", "INSERT", "UPDATE", "DELETE"]
    }
}

fn grants(schema: &str, names: &Names) -> Vec<String> {
    let mut out = Vec::new();
    for (role, kind) in names.each() {
        out.push(format!("GRANT USAGE ON SCHEMA \"{schema}\" TO \"{role}\";"));
        out.push(format!(
            "GRANT {} ON ALL TABLES IN SCHEMA \"{schema}\" TO \"{role}\";",
            table_privileges(kind).join(", ")
        ));
    }
    out
}

fn create(role: &str) -> String {
    format!("CREATE ROLE \"{role}\" NOLOGIN;")
}

/// The SQL an owner (or an administrator with `CREATEROLE` who then hands
/// the grants to the owner) runs to create the missing roles and grant
/// them. Running it again changes nothing.
pub fn script(schema: &str, names: &Names) -> String {
    let mut out = format!(
        "-- RustFlow group roles of deployment schema \"{schema}\".\n\
         -- Creating a role needs CREATEROLE; granting needs the schema owner.\n\
         -- Running this again changes nothing.\n\
         DO $$\nBEGIN\n"
    );
    for (role, _) in names.each() {
        out.push_str(&format!(
            "  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '{role}') THEN\n    {}\n  END IF;\n",
            create(role)
        ));
    }
    out.push_str("END $$;\n");
    for grant in grants(schema, names) {
        out.push_str(&grant);
        out.push('\n');
    }
    out.push_str(&format!(
        "-- Then give each login one role, for example:\n\
         --   GRANT \"{}\" TO task_nodes;\n\
         --   GRANT \"{}\" TO dashboards;\n",
        names.runtime, names.read
    ));
    out
}

/// What [`apply`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Applied {
    /// Roles this session created.
    pub created: Vec<String>,
    /// Roles that are missing because this session may not create roles
    /// (no `CREATEROLE`); their grants were not applied.
    pub not_created: Vec<String>,
    /// Roles whose grants were applied (each existing role).
    pub granted: Vec<String>,
}

impl Applied {
    /// Every role exists and holds its grants.
    pub fn finished(&self) -> bool {
        self.not_created.is_empty()
    }
}

fn role_exists(client: &mut impl GenericClient, role: &str) -> Result<bool, postgres::Error> {
    Ok(client
        .query_opt(
            "SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1",
            &[&role],
        )?
        .is_some())
}

fn schema_exists(client: &mut impl GenericClient, schema: &str) -> Result<bool, postgres::Error> {
    Ok(client
        .query_one(
            "SELECT to_regnamespace(quote_ident($1)) IS NOT NULL",
            &[&schema],
        )?
        .get(0))
}

/// The ways [`apply`] and [`inspect`] fail.
#[derive(Debug)]
pub enum Error {
    /// The schema does not exist.
    NoSchema,
    /// The session may not grant on the schema: it is not its owner.
    NotOwner(String),
    Postgres(postgres::Error),
}

impl From<postgres::Error> for Error {
    fn from(error: postgres::Error) -> Self {
        Self::Postgres(error)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSchema => f.write_str("the deployment schema does not exist"),
            Self::NotOwner(message) => write!(f, "only the schema owner may grant: {message}"),
            Self::Postgres(error) => match error.as_db_error() {
                Some(db) => write!(f, "{} ({})", db.message(), db.code().code()),
                None => write!(f, "{error}"),
            },
        }
    }
}

impl std::error::Error for Error {}

/// Create the missing roles (when this session may) and grant every
/// existing role its privileges on `schema`, in one transaction. Idempotent.
/// A session without `CREATEROLE` still grants the roles that exist and
/// lists the others in [`Applied::not_created`]; only a session that may not
/// grant on the schema (not its owner) fails.
pub fn apply(client: &mut Client, schema: &str, names: &Names) -> Result<Applied, Error> {
    let mut tx = client.transaction()?;
    if !schema_exists(&mut tx, schema)? {
        return Err(Error::NoSchema);
    }
    // PostgreSQL answers a GRANT by a login that holds no grant option with
    // a warning and grants nothing: refuse a non-owner before anything.
    let credential = credential_in(&mut tx, schema)?;
    if !credential.acts_as_owner && !credential.superuser {
        return Err(Error::NotOwner(format!(
            "{} does not own schema {schema} (its owner is {})",
            credential.login, credential.owner
        )));
    }
    let mut applied = Applied::default();
    let mut present = Vec::new();
    for (role, kind) in names.each() {
        if role_exists(&mut tx, role)? {
            present.push((role, kind));
            continue;
        }
        let mut savepoint = tx.transaction()?;
        match savepoint.batch_execute(&create(role)) {
            Ok(()) => {
                savepoint.commit()?;
                applied.created.push(role.to_owned());
                present.push((role, kind));
            }
            Err(error) if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
                savepoint.rollback()?;
                applied.not_created.push(role.to_owned());
            }
            // Another owner command created it meanwhile.
            Err(error) if error.code() == Some(&SqlState::DUPLICATE_OBJECT) => {
                savepoint.rollback()?;
                present.push((role, kind));
            }
            Err(error) => return Err(error.into()),
        }
    }
    for (role, kind) in present {
        let statements = [
            format!("GRANT USAGE ON SCHEMA \"{schema}\" TO \"{role}\""),
            format!(
                "GRANT {} ON ALL TABLES IN SCHEMA \"{schema}\" TO \"{role}\"",
                table_privileges(kind).join(", ")
            ),
        ];
        for statement in statements {
            tx.batch_execute(&statement)?;
        }
        applied.granted.push(role.to_owned());
    }
    tx.commit()?;
    Ok(applied)
}

/// One role as it is now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleState {
    pub name: String,
    pub exists: bool,
    /// The role can log in (it was created or changed by someone else).
    pub can_login: bool,
    /// `USAGE` on the schema.
    pub schema_usage: bool,
    /// `table:PRIVILEGE` this role should hold and does not.
    pub missing: Vec<String>,
    /// The current login holds the role's privileges (an inheriting member).
    pub member: bool,
}

impl RoleState {
    /// The role exists and holds every privilege it should.
    pub fn current(&self) -> bool {
        self.exists && self.schema_usage && self.missing.is_empty()
    }
}

/// The current login, as it relates to the schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    pub login: String,
    /// The schema's owner role.
    pub owner: String,
    /// The login is the owner, or inherits its privileges (it acts as the owner).
    pub acts_as_owner: bool,
    pub superuser: bool,
    /// The login may create roles.
    pub create_role: bool,
}

fn credential_in(client: &mut impl GenericClient, schema: &str) -> Result<Credential, Error> {
    let row = client
        .query_opt(
            "SELECT current_user::text, pg_catalog.pg_get_userbyid(n.nspowner)::text,
                    pg_catalog.pg_has_role(current_user, n.nspowner, 'USAGE'),
                    r.rolsuper, r.rolcreaterole
               FROM pg_catalog.pg_namespace n, pg_catalog.pg_roles r
              WHERE n.nspname = $1 AND r.rolname = current_user",
            &[&schema],
        )?
        .ok_or(Error::NoSchema)?;
    Ok(Credential {
        login: row.get(0),
        owner: row.get(1),
        acts_as_owner: row.get(2),
        superuser: row.get(3),
        create_role: row.get(4),
    })
}

/// The current login's relation to `schema`. Reads catalogs only, so any
/// login may ask, member of a deployment role or not.
pub fn credential(client: &mut Client, schema: &str) -> Result<Credential, Error> {
    credential_in(client, schema)
}

/// Each role of `names` and what it lacks on `schema`. Reads catalogs only.
pub fn inspect(client: &mut Client, schema: &str, names: &Names) -> Result<[RoleState; 2], Error> {
    if !schema_exists(client, schema)? {
        return Err(Error::NoSchema);
    }
    let mut out = Vec::new();
    for (role, kind) in names.each() {
        let row = client.query_opt(
            "SELECT rolcanlogin, pg_catalog.pg_has_role(current_user, oid, 'USAGE')
               FROM pg_catalog.pg_roles WHERE rolname = $1",
            &[&role],
        )?;
        let Some(row) = row else {
            out.push(RoleState {
                name: role.to_owned(),
                exists: false,
                can_login: false,
                schema_usage: false,
                missing: Vec::new(),
                member: false,
            });
            continue;
        };
        let schema_usage: bool = client
            .query_one(
                "SELECT pg_catalog.has_schema_privilege($1, quote_ident($2), 'USAGE')",
                &[&role, &schema],
            )?
            .get(0);
        let mut missing = Vec::new();
        for privilege in table_privileges(kind) {
            for table in client.query(
                "SELECT c.relname::text FROM pg_catalog.pg_class c
                   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
                    AND NOT pg_catalog.has_table_privilege($2, c.oid, $3)
                  ORDER BY 1",
                &[&schema, &role, privilege],
            )? {
                missing.push(format!("{}:{privilege}", table.get::<_, String>(0)));
            }
        }
        missing.sort();
        out.push(RoleState {
            name: role.to_owned(),
            exists: true,
            can_login: row.get(0),
            schema_usage,
            missing,
            member: row.get(1),
        });
    }
    let [read, runtime]: [RoleState; 2] = out.try_into().expect("two roles");
    Ok([read, runtime])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_are_plain_identifiers_short_enough_for_both_names() {
        assert!(valid_prefix("rf_team"));
        assert!(valid_prefix(&"a".repeat(MAX_PREFIX)));
        assert_eq!(format!("{}_{RUNTIME}", "a".repeat(MAX_PREFIX)).len(), 63);
        for bad in [
            "",
            "Team",
            "1team",
            "pg_team",
            "team-a",
            "team a",
            "\"x\"",
            &"a".repeat(MAX_PREFIX + 1),
        ] {
            assert!(!valid_prefix(bad), "{bad}");
            assert!(Names::new(bad).is_none());
        }
        let names = Names::new("sales").unwrap();
        assert_eq!(
            (names.read.as_str(), names.runtime.as_str()),
            ("sales_read", "sales_runtime")
        );
    }

    #[test]
    fn the_script_creates_missing_roles_and_grants_without_owner_powers() {
        let names = Names::new("sales").unwrap();
        let sql = script("rf_sales", &names);
        for expected in [
            "WHERE rolname = 'sales_read'",
            "CREATE ROLE \"sales_read\" NOLOGIN;",
            "CREATE ROLE \"sales_runtime\" NOLOGIN;",
            "GRANT USAGE ON SCHEMA \"rf_sales\" TO \"sales_read\";",
            "GRANT SELECT ON ALL TABLES IN SCHEMA \"rf_sales\" TO \"sales_read\";",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA \"rf_sales\" TO \"sales_runtime\";",
        ] {
            assert!(sql.contains(expected), "{expected}\n{sql}");
        }
        let statements: String = sql
            .lines()
            .filter(|line| !line.trim_start().starts_with("--"))
            .collect();
        for forbidden in [
            "TRUNCATE",
            "TRIGGER",
            "ALL PRIVILEGES",
            "PASSWORD",
            " LOGIN",
            "CREATE ON",
        ] {
            assert!(!statements.contains(forbidden), "{forbidden}");
        }
    }
}
