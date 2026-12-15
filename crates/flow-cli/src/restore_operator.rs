//! Trusted, private PostgreSQL logical-restore operator.
use crate::{private_operator_config::read_private_config, private_postgres_reader::SocketReader};
use flow_model::{
    Error,
    native_task::{Deployment, Rejection, valid_key},
};
use flow_store_postgres::{Error as StoreError, PostgresTasks};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{ffi::OsString, fs, os::unix::fs::MetadataExt, path::Path};

const ARGS: Error = Error("INVALID_ARGUMENTS");
const TARGET: Error = Error("RESTORE_TARGET_UNVERIFIED");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    socket: SocketReader,
    source_system_identifier: String,
    target_system_identifier: String,
    target_database_oid: u32,
}

impl Profile {
    fn valid(&self) -> bool {
        let valid_id = |id: &str| {
            id.parse::<u64>()
                .is_ok_and(|n| n != 0 && n.to_string() == id)
        };
        valid_id(&self.source_system_identifier)
            && valid_id(&self.target_system_identifier)
            && self.source_system_identifier != self.target_system_identifier
            && self.target_database_oid != 0
    }

    fn connect(&self, operator_uid: u32) -> Result<postgres::Client, Error> {
        if !self.valid() || self.socket.socket_owner_uid != operator_uid {
            return Err(TARGET);
        }
        let dir = fs::symlink_metadata(&self.socket.socket_dir).map_err(|_| TARGET)?;
        if dir.mode() & 0o7777 != 0o700 {
            return Err(TARGET);
        }
        let mut client = self
            .socket
            .connect_owner("rustflow_restore_operator", TARGET)?;
        // Pins are recorded by the operator before loading the logical dump;
        // they are not inferred from the copied RustFlow identity.
        let matches: bool = client
            .query_one(
                "SELECT d.oid = $1 AND control.system_identifier::text = $2
                        AND session_user::text = $4 AND current_user = session_user
                        AND inet_server_addr() IS NULL AND NOT pg_is_in_recovery()
                        AND current_setting('listen_addresses') = ''
                 FROM pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_control_system() control
                 WHERE d.datname::text = $3 AND d.datname = current_database()",
                &[
                    &self.target_database_oid,
                    &self.target_system_identifier,
                    &self.socket.database,
                    &self.socket.reader_role,
                ],
            )
            .and_then(|row| row.try_get(0))
            .map_err(|_| TARGET)?;
        if !matches {
            return Err(TARGET);
        }
        Ok(client)
    }
}

#[derive(Clone, Copy)]
enum Action {
    Stage,
    Verify,
    Activate,
    Status,
}

impl Action {
    fn error(self, err: StoreError) -> Error {
        match err {
            StoreError::Rejected(Rejection::Inactive) => Error("RESTORE_IDENTITY_MISMATCH"),
            StoreError::Rejected(Rejection::Conflict) => Error("RESTORE_STATE_CONFLICT"),
            StoreError::Rejected(Rejection::Invalid) => ARGS,
            StoreError::Invariant => Error("RESTORE_INVALID_HISTORY"),
            StoreError::UnsupportedFormat => Error("RESTORE_UNSUPPORTED_CUT"),
            StoreError::Database(_) if matches!(self, Self::Stage | Self::Activate) => {
                Error("RESTORE_MUTATION_UNCONFIRMED")
            }
            _ => Error("RESTORE_CHECK_FAILED"),
        }
    }
}

fn random_uuid_v4_text(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            14 => b == b'4',
            19 => matches!(b, b'8' | b'9' | b'a' | b'b'),
            _ => b.is_ascii_digit() || matches!(b, b'a'..=b'f'),
        })
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [action, profile, namespace, incarnation, rest @ ..] = args else {
        return Err(ARGS);
    };
    let copied = Deployment {
        namespace: namespace
            .to_str()
            .filter(|v| valid_key(v))
            .ok_or(ARGS)?
            .into(),
        incarnation: incarnation
            .to_str()
            .filter(|v| valid_key(v))
            .ok_or(ARGS)?
            .into(),
    };
    let (action, fresh) = match (action.to_str(), rest) {
        (Some("stage"), []) => (Action::Stage, None),
        (Some("verify"), []) => (Action::Verify, None),
        (Some("status"), []) => (Action::Status, None),
        (Some("activate"), [fresh]) => {
            let incarnation = fresh
                .to_str()
                .filter(|v| *v != copied.incarnation && random_uuid_v4_text(v))
                .ok_or(ARGS)?;
            (
                Action::Activate,
                Some(Deployment {
                    namespace: copied.namespace.clone(),
                    incarnation: incarnation.into(),
                }),
            )
        }
        _ => return Err(ARGS),
    };
    let uid = rustix::process::geteuid().as_raw();
    let profile: Profile = read_private_config(Path::new(profile), uid, 8192)?;
    let mut client = profile.connect(uid)?;
    let (name, active) = match action {
        Action::Stage => (
            "stage",
            PostgresTasks::stage_restore_verified(&mut client, &copied).map(|()| false),
        ),
        Action::Verify => (
            "verify",
            PostgresTasks::validate_restore(&mut client, &copied).map(|()| false),
        ),
        Action::Activate => (
            "activate",
            PostgresTasks::activate_restore(&mut client, &copied, fresh.as_ref().ok_or(ARGS)?)
                .map(|()| true),
        ),
        Action::Status => (
            "status",
            PostgresTasks::restore_status(&mut client, &copied),
        ),
    };
    let active = active.map_err(|err| action.error(err))?;
    let identity = fresh.unwrap_or(copied);
    Ok(json!({
        "action": name,
        "namespace": identity.namespace,
        "incarnation": identity.incarnation,
        "active": active,
    }))
}
