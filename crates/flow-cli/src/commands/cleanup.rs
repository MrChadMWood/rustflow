//! Explicit finite managed-content maintenance; Store owns all authority.
use super::Success;
use flow_model::{Error, command, json};
use flow_store::{
    BlobDeletion, DeletionPreview, RetentionPinAction, RetentionPinPreview, RetentionRoot,
    Snapshot, Store,
};
use serde_json::Value;
use std::{ffi::OsString, path::PathBuf};

pub fn execute(arguments: &[OsString]) -> Result<Success, Error> {
    let mut args = arguments.iter();
    let action = args
        .next()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    let subject = args
        .next()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    let (mut workspace, mut profile, mut confirmation) = (None, None, None);
    let mut candidate = false;
    while let Some(flag) = args.next() {
        if flag == "--workspace" && workspace.is_none() {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--confirm" && confirmation.is_none() {
            confirmation = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
    let read = || -> Result<Value, Error> {
        let bytes = flow_inspect::header::read_bounded(
            flow_runtime::source::open_regular(&PathBuf::from(subject))?,
            profile.limits.bytes,
        )?;
        json::parse(&bytes, profile.limits)
    };
    let data = match action {
        "preview" if confirmation.is_none() => {
            serde_json::to_value(Snapshot::open(&workspace, &profile)?.deletion_preview(subject)?)
                .map_err(|_| Error("ENCODE_FAILED"))?
        }
        "availability" if confirmation.is_none() => {
            Snapshot::open(&workspace, &profile)?.blob_availability(subject)?
        }
        "apply" => {
            let preview: DeletionPreview =
                serde_json::from_value(read()?).map_err(|_| Error("INVALID_DELETION_PREVIEW"))?;
            let deletion = BlobDeletion::confirm(
                &workspace,
                &profile,
                &preview,
                confirmation.ok_or(Error("RETENTION_CONFIRMATION_REQUIRED"))?,
            )?;
            deletion.unlink()?;
            deletion.synchronize()?;
            deletion.finish()?
        }
        "resume" => {
            let deletion = BlobDeletion::resume(
                &workspace,
                &profile,
                subject,
                confirmation.ok_or(Error("RETENTION_CONFIRMATION_REQUIRED"))?,
            )?;
            deletion.unlink()?;
            deletion.synchronize()?;
            deletion.finish()?
        }
        "pin-preview" | "unpin-preview" if confirmation.is_none() => {
            let root: RetentionRoot =
                serde_json::from_value(read()?).map_err(|_| Error("INVALID_RETENTION_ROOT"))?;
            serde_json::to_value(Snapshot::open(&workspace, &profile)?.retention_pin_preview(
                &root,
                if action == "pin-preview" {
                    RetentionPinAction::Pin
                } else {
                    RetentionPinAction::Unpin
                },
            )?)
            .map_err(|_| Error("ENCODE_FAILED"))?
        }
        "pin" | "unpin" => {
            let preview: RetentionPinPreview =
                serde_json::from_value(read()?).map_err(|_| Error("INVALID_RETENTION_PREVIEW"))?;
            Store::set_retention_pin(
                &workspace,
                &profile,
                &preview,
                if action == "pin" {
                    RetentionPinAction::Pin
                } else {
                    RetentionPinAction::Unpin
                },
                confirmation.ok_or(Error("RETENTION_CONFIRMATION_REQUIRED"))?,
            )?
        }
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}
