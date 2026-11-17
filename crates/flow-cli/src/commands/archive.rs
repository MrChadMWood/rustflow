//! Explicit development-only passive archive commands. No runtime invocation.
use super::*;
use flow_inspect::archive::{BudgetPolicy, Member};
use rustix::fs::{Mode, OFlags, RenameFlags};
use std::{fs, io::Write, os::unix::fs::DirBuilderExt, path::Path};

fn destination(
    path: &Path,
    name: &str,
    write: impl FnOnce(&mut File) -> Result<(), Error>,
) -> Result<(), Error> {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|_| Error("ARCHIVE_DESTINATION_EXISTS"))?;
    let root = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| Error("ARCHIVE_IO"))?;
    let fd = rustix::fs::openat(
        &root,
        "incomplete",
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )
    .map_err(|_| Error("ARCHIVE_IO"))?;
    let mut file = File::from(fd);
    let result = write(&mut file)
        .and_then(|()| {
            file.flush()
                .and_then(|()| file.sync_all())
                .map_err(|_| Error("ARCHIVE_IO"))
        })
        .and_then(|()| {
            rustix::fs::renameat_with(&root, "incomplete", &root, name, RenameFlags::NOREPLACE)
                .map_err(|_| Error("ARCHIVE_IO"))
        })
        .and_then(|()| rustix::fs::fsync(&root).map_err(|_| Error("ARCHIVE_IO")));
    if result.is_err() {
        let _ = rustix::fs::unlinkat(&root, "incomplete", rustix::fs::AtFlags::empty());
        let _ = rustix::fs::unlinkat(&root, name, rustix::fs::AtFlags::empty());
        let _ = fs::remove_dir(path);
    }
    result
}

pub fn execute(args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let action = args
        .next()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    if !matches!(action, "export" | "inspect" | "report") {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let mut options = std::collections::BTreeMap::new();
    let mut candidate = false;
    let mut outputs = false;
    let mut source = false;
    while let Some(flag) = args.next() {
        let flag = flag.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
        match flag {
            "--candidate-profile" if !candidate => candidate = true,
            "--include-outputs" if !outputs => outputs = true,
            "--include-source" if !source => source = true,
            "--profile" | "--workspace" | "--workflow" | "--input" | "--output"
            | "--archive-budget" => {
                let value = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
                if options.insert(flag, value).is_some() {
                    return Err(Error("INVALID_ARGUMENTS"));
                }
            }
            _ => return Err(Error("INVALID_ARGUMENTS")),
        }
    }
    let profile = options
        .remove("--profile")
        .ok_or(Error("PROFILE_REQUIRED"))?;
    let profile = flow_inspect::profile::load(
        File::open(profile).map_err(|_| Error("READ_FAILED"))?,
        candidate,
    )?;
    let policy = match options.remove("--archive-budget").and_then(|s| s.to_str()) {
        None | Some("source-profile") => BudgetPolicy::SourceProfile,
        Some("development-20261116") => BudgetPolicy::Development20261116,
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let output = options.remove("--output").map(PathBuf::from);
    let data = if action == "export" {
        let workspace = PathBuf::from(
            options
                .remove("--workspace")
                .ok_or(Error("INVALID_ARGUMENTS"))?,
        );
        let id = options
            .remove("--workflow")
            .and_then(|s| s.to_str())
            .ok_or(Error("INVALID_ARGUMENTS"))?;
        if !options.is_empty() {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        let output = output.ok_or(Error("INVALID_ARGUMENTS"))?;
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if parent
            .canonicalize()
            .map_err(|_| Error("ARCHIVE_IO"))?
            .starts_with(workspace.canonicalize().map_err(|_| Error("READ_FAILED"))?)
        {
            return Err(Error("INVALID_ARCHIVE_DESTINATION"));
        }
        let snapshot = flow_store::Snapshot::open(&workspace, &profile)?;
        let archive = snapshot.archive_workflow(id, outputs, source)?;
        // Bound the retained payload handles plus the fixed native SQLite,
        // guard/root, staging and standard-stream handles conservatively.
        if archive
            .payload_count()
            .checked_add(16)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > profile.limit("live_descriptors")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut members = Vec::new();
        for index in 0..archive.payload_count() {
            let (path, digest, size, reader) = archive.payload(index)?;
            members.push(Member {
                path: path.to_owned(),
                digest: digest.to_owned(),
                size: usize::try_from(size).map_err(|_| Error("RESOURCE_LIMIT"))?,
                reader: Box::new(reader),
            });
        }
        let mut bytes = 0;
        destination(&output, "archive.lfar", |file| {
            bytes = flow_inspect::archive::write_with_final_check(
                file,
                archive.view(),
                &profile,
                policy,
                &mut members,
                || archive.ensure_live(),
            )?;
            Ok(())
        })?;
        object!({"scope":"ordinary-workflow/1","archive_bytes":bytes.to_string(),"budget_policy":policy.name(),"read_cut":archive.view()["workspace"]["read_cut"],"status":"DEVELOPMENT_ONLY"})
    } else {
        if outputs || source {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        let input = options
            .remove("--input")
            .ok_or(Error("INVALID_ARGUMENTS"))?;
        if !options.is_empty() {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        let fd = rustix::fs::open(
            Path::new(input),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .map_err(|_| Error("READ_FAILED"))?;
        let file = File::from(fd);
        if !file.metadata().map_err(|_| Error("READ_FAILED"))?.is_file() {
            return Err(Error("UNSUPPORTED_INPUT"));
        }
        let view = flow_inspect::archive::read(file, &profile, policy)?;
        if action == "report" {
            destination(
                &output.ok_or(Error("INVALID_ARGUMENTS"))?,
                "report.html",
                |file| flow_inspect::report::write(file, &view, &profile),
            )?;
        } else if output.is_some() {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        view
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_staging_does_not_publish_and_existing_destination_is_preserved() {
        let root = PathBuf::from("/tmp/opencode")
            .join(format!("archive-staging-{}", crate::command_id().unwrap()));
        assert_eq!(
            destination(&root, "archive.lfar", |file| {
                file.write_all(b"unpublished bytes").unwrap();
                Err(Error("ARCHIVE_IO"))
            }),
            Err(Error("ARCHIVE_IO"))
        );
        assert!(!root.exists());
        fs::create_dir(&root).unwrap();
        fs::write(root.join("user-data"), b"preserved").unwrap();
        assert_eq!(
            destination(&root, "archive.lfar", |_| panic!("must not write")),
            Err(Error("ARCHIVE_DESTINATION_EXISTS"))
        );
        assert_eq!(fs::read(root.join("user-data")).unwrap(), b"preserved");
        fs::remove_file(root.join("user-data")).unwrap();
        fs::remove_dir(root).unwrap();
    }
}
