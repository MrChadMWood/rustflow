//! The v2 schema, described once and rendered to both SQL dialects.
//!
//! The description owns the table and column set, keys, state vocabularies,
//! immutability and the claim indexes. A backend owns only its dialect
//! (types, schema qualification, trigger syntax), which is what the two
//! renderers here are. Constraints state invariants; none encodes a route.

use crate::rows::*;

/// On-disk format marker. Stored in `deployment.format` on both backends and
/// as SQLite `user_version`. Any other value is refused, never interpreted.
pub const FORMAT: i64 = 206;
pub const SQLITE_APPLICATION_ID: i32 = 0x5246_5431;
/// Default PostgreSQL schema name. The name is a parameter of the renderer.
pub const POSTGRES_SCHEMA: &str = "flow_native_v2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Text,
    Int,
    Bool,
    Bytes,
    /// Backend-assigned ascending integer; always the sole primary key.
    Serial,
}

#[derive(Debug, Clone, Copy)]
pub struct Column {
    pub name: &'static str,
    pub ty: Type,
    pub nullable: bool,
    /// Never updated after insert; enforced by a generated trigger.
    pub immutable: bool,
    /// Closed vocabulary of a text column.
    pub one_of: Option<&'static [&'static str]>,
}

const fn col(name: &'static str, ty: Type) -> Column {
    Column {
        name,
        ty,
        nullable: false,
        immutable: true,
        one_of: None,
    }
}

impl Column {
    const fn null(mut self) -> Self {
        self.nullable = true;
        self
    }
    const fn mutable(mut self) -> Self {
        self.immutable = false;
        self
    }
    const fn one_of(mut self, names: &'static [&'static str]) -> Self {
        self.one_of = Some(names);
        self
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Index {
    pub name: &'static str,
    pub columns: &'static [&'static str],
    pub unique: bool,
    /// Partial index over rows whose text column is one of these values.
    pub where_in: Option<(&'static str, &'static [&'static str])>,
    /// Partial index over rows where this column is present.
    pub where_present: Option<&'static str>,
    /// Partial index over rows where this column is absent.
    pub where_absent: Option<&'static str>,
}

const fn index(name: &'static str, columns: &'static [&'static str]) -> Index {
    Index {
        name,
        columns,
        unique: false,
        where_in: None,
        where_present: None,
        where_absent: None,
    }
}

impl Index {
    const fn unique(mut self) -> Self {
        self.unique = true;
        self
    }
    const fn where_in(mut self, column: &'static str, values: &'static [&'static str]) -> Self {
        self.where_in = Some((column, values));
        self
    }
    const fn where_present(mut self, column: &'static str) -> Self {
        self.where_present = Some(column);
        self
    }
    const fn where_absent(mut self, column: &'static str) -> Self {
        self.where_absent = Some(column);
        self
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Table {
    pub name: &'static str,
    pub columns: &'static [Column],
    pub primary_key: &'static [&'static str],
    pub indexes: &'static [Index],
    /// Dialect-neutral comparisons over this table's columns.
    pub checks: &'static [&'static str],
    /// Rows may be deleted. False for everything except rebuildable hints.
    pub deletable: bool,
}

use Type::{Bool, Bytes, Int, Serial, Text};

pub const TABLES: &[Table] = &[
    Table {
        name: "deployment",
        columns: &[
            col("singleton", Int),
            col("namespace", Text),
            col("incarnation", Text).mutable(),
            col("active", Bool).mutable(),
            col("format", Int),
        ],
        primary_key: &["singleton"],
        indexes: &[],
        checks: &["singleton = 1"],
        deletable: false,
    },
    Table {
        name: "deployment_incarnation",
        columns: &[col("incarnation", Text), col("activated_at_ms", Int)],
        primary_key: &["incarnation"],
        indexes: &[],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "plan",
        columns: &[col("revision", Text), col("document", Bytes)],
        primary_key: &["revision"],
        indexes: &[],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "run",
        columns: &[
            col("run", Text),
            col("revision", Text),
            col("parameters", Text),
            col("created_at_ms", Int),
            col("deadline_at_ms", Int).null(),
            col("max_running", Int).null(),
            col("tasks", Int),
            col("sealed", Bool).mutable(),
            col("cancel_requested_at_ms", Int).null().mutable(),
        ],
        primary_key: &["run"],
        indexes: &[],
        checks: &["tasks >= 0"],
        deletable: false,
    },
    Table {
        name: "invocation",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("revision", Text),
            col("state", Text).mutable().one_of(InvocationState::NAMES),
            col("epoch", Int).mutable(),
            col("retries_used", Int).mutable(),
            col("not_before_ms", Int).mutable(),
            col("deadline_at_ms", Int).null(),
            col("attempt_timeout_ms", Int).null(),
            col("definition", Text),
            col("inputs", Text),
            col("output_contract", Text),
            col("output_slots", Text),
            col("loss_policy", Text).one_of(LOSS_POLICY_NAMES),
            col("queue", Text),
            col("trigger_rule", Text).one_of(TriggerRule::NAMES),
            col("retry", Text).null(),
            col("failure", Text).null().mutable(),
            col("cancel_requested", Bool).mutable(),
            col("writes", Text),
            col("once", Bool),
            col("placement", Text),
            col("checkpoint", Text).null(),
        ],
        primary_key: &["run", "task"],
        indexes: &[
            // Claim discovery: the durable ready projection in claim order.
            index("invocation_claimable", &["not_before_ms", "run", "task"])
                .where_in("state", &["ready", "retry_wait", "deferred"]),
            // Reconcile sweep.
            index("invocation_waiting", &["run", "task"]).where_in("state", &["waiting"]),
            // Run concurrency budget.
            index("invocation_running", &["run"]).where_in("state", &["running"]),
        ],
        checks: &["epoch >= 0", "retries_used >= 0"],
        deletable: false,
    },
    Table {
        name: "edge",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("predecessor", Text),
            col("kind", Text).one_of(EdgeKind::NAMES),
            col("slot", Text).null(),
            col("parameter", Text).null(),
            col("optional", Bool),
            col("binding", Int),
        ],
        primary_key: &["run", "task", "predecessor", "binding"],
        indexes: &[index("edge_successor", &["run", "predecessor", "task"])],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "attempt",
        columns: &[
            col("id", Text),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("worker_incarnation", Text),
            col("deployment_incarnation", Text),
            col("state", Text).mutable().one_of(AttemptState::NAMES),
            col("lease_until_ms", Int).mutable(),
            col("started_at_ms", Int),
            col("ended_at_ms", Int).null().mutable(),
            col("commit_id", Text).null().mutable(),
            col("status", Text)
                .null()
                .mutable()
                .one_of(OUTCOME_STATUS_NAMES),
            col("outcome", Text).null().mutable(),
            col("failure_class", Text).null().mutable(),
            col("report", Bytes).mutable(),
            col("placement", Text),
        ],
        primary_key: &["id"],
        indexes: &[
            index("attempt_epoch", &["run", "task", "epoch"]).unique(),
            index("attempt_commit", &["commit_id"])
                .unique()
                .where_present("commit_id"),
            // Expiry discovery.
            index("attempt_lease", &["lease_until_ms"]).where_in("state", &["running"]),
        ],
        checks: &["epoch > 0"],
        deletable: false,
    },
    Table {
        name: "acceptance",
        columns: &[
            col("commit_id", Text),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("attempt", Text),
            col("status", Text).one_of(OUTCOME_STATUS_NAMES),
            col("outcome", Text),
            col("accepted_at_ms", Int),
        ],
        primary_key: &["commit_id"],
        // At most one accepted outcome per invocation.
        indexes: &[index("acceptance_invocation", &["run", "task"]).unique()],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "output",
        columns: &[
            col("commit_id", Text),
            col("slot", Text),
            col("codec_contract", Text),
            col("representation", Text).one_of(Representation::NAMES),
            // Identity of the artifact store of an external value.
            col("store", Text).null(),
            // The value when inline; empty when external.
            col("bytes", Bytes),
            col("size", Int),
            col("digest", Text),
        ],
        primary_key: &["commit_id", "slot"],
        indexes: &[],
        checks: &[
            "size >= 0",
            "(representation = 'external') = (store IS NOT NULL)",
            "representation = 'inline' OR length(bytes) = 0",
        ],
        deletable: false,
    },
    // The checkpoint a dispatch committed when it deferred. Immutable; one
    // per dispatch that deferred.
    Table {
        name: "checkpoint",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("commit_id", Text),
            col("codec_contract", Text),
            col("representation", Text).one_of(Representation::NAMES),
            col("store", Text).null(),
            col("bytes", Bytes),
            col("size", Int),
            col("digest", Text),
            col("delay_ms", Int),
            col("wake_at_ms", Int),
            col("committed_at_ms", Int),
        ],
        primary_key: &["run", "task", "epoch"],
        indexes: &[index("checkpoint_commit", &["commit_id"]).unique()],
        checks: &[
            "epoch > 0",
            "size >= 0",
            "delay_ms > 0",
            "(representation = 'external') = (store IS NOT NULL)",
            "representation = 'inline' OR length(bytes) = 0",
        ],
        deletable: false,
    },
    // Guard 8's memory: a committed output whose bytes a worker could not
    // read. Keyed by the output alone, so every consumer sees it.
    Table {
        name: "input_unavailable",
        columns: &[
            col("commit_id", Text),
            col("slot", Text),
            col("state", Text).mutable().one_of(InputFaultState::NAMES),
            col("fault", Text).mutable().one_of(InputFault::NAMES),
            col("run", Text).mutable(),
            col("task", Text).mutable(),
            col("epoch", Int).mutable(),
            col("reported_at_ms", Int).mutable(),
            col("reports", Int).mutable(),
            col("cleared_at_ms", Int).null().mutable(),
        ],
        primary_key: &["commit_id", "slot"],
        // Listing of what blocks consumers now.
        indexes: &[
            index("input_unavailable_open", &["commit_id", "slot"]).where_in("state", &["open"])
        ],
        checks: &["epoch > 0", "reports > 0"],
        deletable: false,
    },
    Table {
        name: "worker",
        columns: &[
            col("incarnation", Text),
            col("deployment_incarnation", Text),
            col("logical_id", Text),
            col("host", Text),
            col("registered_at_ms", Int),
            col("capability_revision", Text).mutable(),
            col("drain_requested_at_ms", Int).null().mutable(),
        ],
        primary_key: &["incarnation"],
        indexes: &[],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "event_outbox",
        columns: &[
            col("seq", Serial),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("kind", Text).one_of(EventKind::NAMES),
            col("commit_id", Text).null(),
            col("at_ms", Int),
            col("exported", Bool).mutable(),
            // History export batch reserving this row (`history_batch`);
            // absent until a reservation names it.
            col("batch", Text).null().mutable(),
        ],
        primary_key: &["seq"],
        indexes: &[
            index("event_transition", &["run", "task", "epoch", "kind"]).unique(),
            // History reservation: unreserved rows by commit id.
            index("event_unbatched", &["commit_id"]).where_absent("batch"),
            // Batch membership.
            index("event_batch", &["batch", "commit_id"]).where_present("batch"),
        ],
        checks: &[],
        deletable: false,
    },
    Table {
        // One history export reservation (`PROTOCOLS.md` section 5): its
        // members are the `event_outbox` rows naming it. The manifest pin
        // is recorded once, at acknowledgement.
        name: "history_batch",
        columns: &[
            col("batch", Text),
            col("incarnation", Text),
            col("reserved_at_ms", Int),
            col("manifest_sha256", Text).null().mutable(),
            col("manifest_size", Int).null().mutable(),
        ],
        primary_key: &["batch"],
        indexes: &[index("history_batch_open", &["batch"]).where_absent("manifest_sha256")],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "propagation",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("after_task", Text).null().mutable(),
        ],
        primary_key: &["run", "task"],
        indexes: &[],
        checks: &[],
        deletable: true,
    },
    // The lock anchor of every scope of one asset or resource, and the
    // counter its reservations and releases draw generations from.
    Table {
        name: "scope_generation",
        columns: &[
            col("kind", Text).one_of(ScopeKind::NAMES),
            col("name", Text),
            col("generation", Int).mutable(),
        ],
        primary_key: &["kind", "name"],
        indexes: &[],
        checks: &["generation >= 0"],
        deletable: false,
    },
    Table {
        name: "reservation",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("kind", Text).one_of(ScopeKind::NAMES),
            col("name", Text),
            col("slice", Text),
            col("generation", Int),
            col("state", Text).mutable().one_of(ReservationState::NAMES),
        ],
        primary_key: &["run", "task", "epoch", "kind", "name", "slice"],
        // Guard 10: who excludes writers of this asset or resource now.
        indexes: &[index("reservation_active", &["kind", "name", "slice"])
            .where_in("state", &["reserved", "held"])],
        checks: &["epoch > 0", "generation > 0"],
        deletable: false,
    },
    // Keyed by the once-only target alone, never by run, attempt or worker.
    Table {
        name: "once_admission",
        columns: &[
            col("name", Text),
            col("slice", Text),
            col("run", Text).mutable(),
            col("task", Text).mutable(),
            col("epoch", Int).mutable(),
            col("state", Text).mutable().one_of(OnceState::NAMES),
            col("repeat_authorised", Bool).mutable(),
            col("admitted_at_ms", Int).mutable(),
        ],
        primary_key: &["name", "slice"],
        indexes: &[index("once_owner", &["run", "task"])],
        checks: &["epoch > 0"],
        deletable: false,
    },
    Table {
        name: "hold",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("reason", Text).one_of(HoldReason::NAMES),
            col("commit_id", Text).null(),
            col("opened_at_ms", Int),
            col("state", Text).mutable().one_of(HoldState::NAMES),
        ],
        primary_key: &["run", "task", "epoch"],
        // Recovery listing.
        indexes: &[index("hold_open", &["run", "task", "epoch"]).where_in("state", &["open"])],
        checks: &[],
        deletable: false,
    },
    Table {
        name: "resolution",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("action", Text).one_of(ResolutionAction::NAMES),
            col("actor", Text),
            col("explanation", Text),
            col("evidence", Text).null(),
            col("commit_id", Text).null(),
            col("scopes", Text),
            col("digest", Text),
            col("at_ms", Int),
        ],
        primary_key: &["run", "task", "epoch", "action"],
        indexes: &[],
        checks: &[],
        deletable: false,
    },
    // Accepted capability documents, content-addressed by revision.
    Table {
        name: "capability",
        columns: &[col("revision", Text), col("document", Text)],
        primary_key: &["revision"],
        indexes: &[],
        checks: &[],
        deletable: false,
    },
    // Published routing policies; the greatest generation is current.
    Table {
        name: "route_policy",
        columns: &[
            col("generation", Int),
            col("revision", Text),
            col("document", Text),
            col("published_at_ms", Int),
        ],
        primary_key: &["generation"],
        indexes: &[],
        checks: &["generation > 0"],
        deletable: false,
    },
    Table {
        name: "task_group",
        columns: &[
            col("policy", Int),
            col("name", Text),
            col("tasks", Text),
            col("children", Text),
        ],
        primary_key: &["policy", "name"],
        indexes: &[],
        checks: &["policy > 0"],
        deletable: false,
    },
    // Current owner generation of each owned scheduling domain (guard 6).
    Table {
        name: "domain",
        columns: &[
            col("name", Text),
            col("generation", Int).mutable(),
            col("owner", Text).null().mutable(),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &["generation > 0"],
        deletable: false,
    },
    Table {
        name: "domain_generation",
        columns: &[
            col("name", Text),
            col("generation", Int),
            col("owner", Text).null(),
            col("changed_at_ms", Int),
        ],
        primary_key: &["name", "generation"],
        indexes: &[],
        checks: &["generation > 0"],
        deletable: false,
    },
    // The link of a linked rerun to its parent run, with the decision its
    // submission took. Immutable.
    Table {
        name: "run_link",
        columns: &[
            col("run", Text),
            col("parent", Text),
            col("request", Text),
            col("decision", Bytes),
        ],
        primary_key: &["run"],
        indexes: &[index("run_link_parent", &["parent", "run"])],
        checks: &[],
        deletable: false,
    },
    // An invocation of a linked run bound to an accepted outcome of another
    // run instead of running. Immutable.
    Table {
        name: "binding",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("source_run", Text),
            col("commit_id", Text),
        ],
        primary_key: &["run", "task"],
        indexes: &[],
        checks: &[],
        deletable: false,
    },
];

pub fn table(name: &str) -> Option<&'static Table> {
    TABLES.iter().find(|table| table.name == name)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Sqlite,
    Postgres,
}

fn quoted(name: &str) -> String {
    format!("\"{name}\"")
}

fn list(names: &[&str]) -> String {
    names
        .iter()
        .map(|name| quoted(name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn literals(values: &[&str]) -> String {
    values
        .iter()
        .map(|value| format!("'{value}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render(dialect: Dialect, schema: Option<&str>) -> Vec<String> {
    let qualify = |name: &str| match schema {
        Some(schema) => format!("{}.{}", quoted(schema), quoted(name)),
        None => quoted(name),
    };
    let mut statements = Vec::new();
    if let Some(schema) = schema {
        statements.push(format!("CREATE SCHEMA {}", quoted(schema)));
        statements.push(format!(
            "CREATE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION '%: % rejected', TG_TABLE_NAME, TG_ARGV[0]; END $$",
            qualify("reject_change")
        ));
    }
    for table in TABLES {
        let mut parts = Vec::new();
        for column in table.columns {
            let ty = match (dialect, column.ty) {
                (Dialect::Sqlite, Type::Text) => "TEXT",
                (Dialect::Sqlite, Type::Int | Type::Bool) => "INTEGER",
                (Dialect::Sqlite, Type::Bytes) => "BLOB",
                (Dialect::Sqlite, Type::Serial) => "INTEGER PRIMARY KEY AUTOINCREMENT",
                // Byte order, as SQLite's BINARY and Rust's `str` order: claim
                // order and lock order must not depend on the database locale.
                (Dialect::Postgres, Type::Text) => "text COLLATE \"C\"",
                (Dialect::Postgres, Type::Int) => "bigint",
                (Dialect::Postgres, Type::Bool) => "boolean",
                (Dialect::Postgres, Type::Bytes) => "bytea",
                (Dialect::Postgres, Type::Serial) => {
                    "bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY"
                }
            };
            let name = quoted(column.name);
            let mut part = format!("{name} {ty}");
            if !column.nullable && column.ty != Type::Serial {
                part.push_str(" NOT NULL");
            }
            if let Some(values) = column.one_of {
                part.push_str(&format!(" CHECK ({name} IN ({}))", literals(values)));
            }
            if dialect == Dialect::Sqlite && column.ty == Type::Bool {
                part.push_str(&format!(" CHECK ({name} IN (0, 1))"));
            }
            parts.push(part);
        }
        if table.columns.iter().all(|column| column.ty != Type::Serial) {
            parts.push(format!("PRIMARY KEY ({})", list(table.primary_key)));
        }
        for check in table.checks {
            parts.push(format!("CHECK ({check})"));
        }
        let strict = if dialect == Dialect::Sqlite {
            " STRICT"
        } else {
            ""
        };
        statements.push(format!(
            "CREATE TABLE {} (\n  {}\n){strict}",
            qualify(table.name),
            parts.join(",\n  ")
        ));
        for index in table.indexes {
            let predicate = match (index.where_in, index.where_present, index.where_absent) {
                (Some((column, values)), _, _) => {
                    format!(" WHERE {} IN ({})", quoted(column), literals(values))
                }
                (None, Some(column), _) => format!(" WHERE {} IS NOT NULL", quoted(column)),
                (None, None, Some(column)) => format!(" WHERE {} IS NULL", quoted(column)),
                (None, None, None) => String::new(),
            };
            statements.push(format!(
                "CREATE {}INDEX {} ON {} ({}){predicate}",
                if index.unique { "UNIQUE " } else { "" },
                quoted(index.name),
                qualify(table.name),
                list(index.columns)
            ));
        }
        let immutable: Vec<&str> = table
            .columns
            .iter()
            .filter(|column| column.immutable)
            .map(|column| column.name)
            .collect();
        let mut guard = |suffix: &str, event: String, what: &str| {
            let name = quoted(&format!("{}_{suffix}", table.name));
            let on = qualify(table.name);
            statements.push(match dialect {
                Dialect::Sqlite => format!(
                    "CREATE TRIGGER {name} BEFORE {event} ON {on} BEGIN \
                     SELECT RAISE(ABORT, '{}: {what} rejected'); END",
                    table.name
                ),
                Dialect::Postgres => format!(
                    "CREATE TRIGGER {name} BEFORE {event} ON {on} FOR EACH ROW \
                     EXECUTE FUNCTION {}('{what}')",
                    qualify("reject_change")
                ),
            });
        };
        if !immutable.is_empty() {
            guard(
                "immutable",
                format!("UPDATE OF {}", list(&immutable)),
                "immutable column update",
            );
        }
        if !table.deletable {
            guard("no_delete", "DELETE".to_owned(), "delete");
        }
    }
    statements
}

/// SQLite DDL statements, in order, for an empty database.
pub fn render_sqlite() -> Vec<String> {
    render(Dialect::Sqlite, None)
}

/// PostgreSQL DDL statements, in order. Creates `schema` and everything in it.
/// `schema` must be a plain identifier (`[a-z_][a-z0-9_]*`, at most 63 bytes).
pub fn render_postgres(schema: &str) -> Option<Vec<String>> {
    let valid = !schema.is_empty()
        && schema.len() <= 63
        && !schema.starts_with(|c: char| c.is_ascii_digit())
        && schema
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    valid.then(|| render(Dialect::Postgres, Some(schema)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn description_is_internally_consistent() {
        for table in TABLES {
            let has = |name: &str| table.columns.iter().any(|column| column.name == name);
            assert!(
                table.primary_key.iter().all(|name| has(name)),
                "{}",
                table.name
            );
            for index in table.indexes {
                assert!(index.columns.iter().all(|name| has(name)), "{}", index.name);
                if let Some((column, _)) = index.where_in {
                    assert!(has(column), "{}", index.name);
                }
                if let Some(column) = index.where_present.or(index.where_absent) {
                    assert!(has(column), "{}", index.name);
                }
            }
            // Keys never change, so the generated guards cover identity.
            for key in table.primary_key {
                let column = table.columns.iter().find(|c| c.name == *key).unwrap();
                assert!(column.immutable && !column.nullable, "{}.{key}", table.name);
            }
        }
        let names: std::collections::BTreeSet<_> = TABLES.iter().map(|t| t.name).collect();
        assert_eq!(names.len(), TABLES.len());
    }

    #[test]
    fn both_dialects_render_the_same_tables_columns_and_vocabularies() {
        let sqlite = render_sqlite().join(";\n");
        let postgres = render_postgres(POSTGRES_SCHEMA).unwrap().join(";\n");
        for table in TABLES {
            assert!(sqlite.contains(&format!("CREATE TABLE \"{}\" (", table.name)));
            assert!(postgres.contains(&format!(
                "CREATE TABLE \"{POSTGRES_SCHEMA}\".\"{}\" (",
                table.name
            )));
            assert_eq!(
                sqlite.contains(&format!("\"{}_no_delete\"", table.name)),
                !table.deletable
            );
            assert_eq!(
                postgres.contains(&format!("\"{}_no_delete\"", table.name)),
                !table.deletable
            );
        }
        for state in InvocationState::NAMES {
            assert!(sqlite.contains(&format!("'{state}'")));
            assert!(postgres.contains(&format!("'{state}'")));
        }
        assert!(postgres.contains("\"bytes\" bytea NOT NULL"));
        // Byte-order text on PostgreSQL, as SQLite and Rust compare.
        assert!(postgres.contains("\"task\" text COLLATE \"C\" NOT NULL"));
        assert!(sqlite.contains("\"bytes\" BLOB NOT NULL"));
        assert!(render_postgres("Robert'); DROP").is_none());
        assert!(render_postgres("team_a").is_some());
    }
}
