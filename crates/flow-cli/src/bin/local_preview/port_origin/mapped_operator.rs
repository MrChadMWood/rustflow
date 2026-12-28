//! Installed operator entry for the owner-provisioned SQLite window and
//! partition registry routes.
use flow_model::Error;
use serde_json::Value;
use std::ffi::OsString;

const REFUSED: Error = Error("MAPPED_OPERATOR_REFERENCE_REFUSED");

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let uid = rustix::process::getuid().as_raw();
    if uid != rustix::process::geteuid().as_raw() {
        return Err(REFUSED);
    }
    if let [verb, operands @ ..] = args
        && let Some(
            verb @ ("bind-window" | "run-window" | "inspect-window" | "init-partitions"
            | "register-partition"),
        ) = verb.to_str()
    {
        return super::ordinary_window::execute(verb, operands, uid);
    }
    Err(Error("INVALID_ARGUMENTS"))
}
