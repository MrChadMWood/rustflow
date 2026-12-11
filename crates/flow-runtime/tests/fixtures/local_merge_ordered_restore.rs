//! Source-built, passive restore of the exact settled ordered fixture.
use super::*;

pub(super) struct Restore<'a> {
    pub engine: &'a Path,
    pub native: &'a Path,
    pub cas: &'a Path,
    pub deployment: &'a Deployment,
}

impl Restore<'_> {
    fn command(&self, action: &str, db: &Path) -> Command {
        let mut cmd = command_as(self.engine, self.native.parent().unwrap(), Some(OPERATOR));
        cmd.arg(action).arg("--db").arg(db);
        cmd
    }

    fn pinned(&self, action: &str, db: &Path) -> Command {
        let mut cmd = self.command(action, db);
        cmd.args(["--expect-incarnation", &self.deployment.incarnation]);
        cmd
    }

    pub(super) fn reject_unsettled(&self) {
        refused(
            self.pinned("recovery-deactivate", self.native)
                .output()
                .unwrap(),
            "local recovery could not be confirmed",
        );
    }

    pub(super) fn prove(
        &self,
        (source, cut): (&str, i64),
        commits: &[&str],
        members: [&Singleton; 2],
    ) -> PathBuf {
        let verify = |action, db: &Path| {
            self.pinned(action, db)
                .arg("--artifact-root")
                .arg(self.cas)
                .output()
                .unwrap()
        };
        let reject = |out| refused(out, "local recovery could not be confirmed");
        let mut original_owner = SqliteTaskStore::open(self.native).unwrap();
        let target = self.native.with_file_name("ordered-inactive.sqlite");
        let copy = || {
            self.pinned("recovery-copy", self.native)
                .arg("--target-db")
                .arg(&target)
                .arg("--artifact-root")
                .arg(self.cas)
                .output()
                .unwrap()
        };
        let status = |db: &Path| json_reply(self.command("recovery-status", db).output().unwrap());
        assert_eq!(status(self.native)["active"], true);
        reject(copy());
        assert!(!target.exists());
        let inactive = json_reply(
            self.pinned("recovery-deactivate", self.native)
                .output()
                .unwrap(),
        );
        assert_eq!(
            inactive,
            json!({
                "version":1, "namespace":self.deployment.namespace,
                "incarnation":self.deployment.incarnation, "active":false,
            })
        );
        let original = SqliteTaskStore::open_read_only(self.native).unwrap();
        let capture = original.capture_batches(source, cut, 0, 8).unwrap();
        assert_eq!(capture.batches.len(), 2);
        assert_eq!(original.checkpoint(source).unwrap().revision, cut);
        let input = &capture.batches[1].materializations[0].artifact;
        let blob = self
            .cas
            .join(input.workspace_id())
            .join(input.local_blob_name().unwrap());
        let offline = self.native.with_file_name("offline-orders-artifact");
        fs::rename(&blob, &offline).unwrap();
        reject(copy());
        assert!(!target.exists());
        fs::rename(&offline, &blob).unwrap();
        assert_eq!(json_reply(copy()), inactive);
        assert_eq!(status(&target), inactive);
        assert_eq!(json_reply(verify("recovery-validate", &target)), inactive);
        let mode = fs::metadata(&blob).unwrap().permissions();
        fs::rename(&blob, &offline).unwrap();
        fs::write(&blob, vec![b'x'; input.byte_count() as usize]).unwrap();
        assign_role(&blob, OPERATOR);
        fs::set_permissions(&blob, mode).unwrap();
        reject(verify("recovery-validate", &target));
        fs::rename(offline, &blob).unwrap();
        assert_eq!(json_reply(verify("recovery-validate", &target)), inactive);
        reject(self.pinned("recovery-validate", &target).output().unwrap()); // No artifact custody.
        assert!(
            SqliteTaskStore::restore_inactive(self.native, &target.with_extension("generic"))
                .is_err()
        );
        reject(verify("recovery-activate", &target));
        assert!(
            SqliteTaskStore::open(&target)
                .unwrap()
                .activate_restored()
                .is_err()
        );
        assert_eq!(status(&target), inactive);
        assert_eq!(status(self.native), inactive);

        let restored = SqliteTaskStore::open_read_only(&target).unwrap();
        assert_eq!(
            restored.capture_batches(source, cut, 0, 8).unwrap(),
            capture
        );
        assert_eq!(
            restored.checkpoint(source).unwrap(),
            original.checkpoint(source).unwrap()
        );
        assert_eq!(
            restored.trigger_cursor(SENSOR).unwrap(),
            original.trigger_cursor(SENSOR).unwrap()
        );
        for commit in commits {
            let receipt = original.lookup(commit).unwrap().unwrap();
            assert_eq!(restored.lookup(commit).unwrap(), Some(receipt.clone()));
            assert!(matches!(
                original_owner.renew(&receipt.completion.fence, 60_000),
                Err(flow_store::native_task::CommandError::Rejected(
                    flow_model::native_task::Rejection::Inactive
                ))
            ));
        }
        for load in members {
            let scope = load.intent.scope();
            let input = &load.intent.inputs()[0];
            let accepted = original
                .read_consumed_input_confirmation(scope, input)
                .unwrap()
                .unwrap();
            assert_eq!(
                restored
                    .read_consumed_input_confirmation(scope, input)
                    .unwrap(),
                Some(accepted)
            );
            assert_eq!(
                restored
                    .plan_capture_inputs(&load.exact.as_request())
                    .unwrap(),
                original
                    .plan_capture_inputs(&load.exact.as_request())
                    .unwrap()
            );
            assert!(
                restored
                    .inspect_held_consumption(&load.id)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                restored.lookup_held_resolutions(&load.id).unwrap(),
                original.lookup_held_resolutions(&load.id).unwrap()
            );
            let resolution = original
                .lookup_consumption_reconciliation(&load.id)
                .unwrap();
            assert_eq!(
                restored
                    .lookup_consumption_reconciliation(&load.id)
                    .unwrap(),
                resolution
            );
        }
        drop(restored);

        // Another approved scheduled cut is not interchangeable. Preserve
        // the tables and row counts but cross the original capture binding.
        let crossed = target.with_extension("crossed");
        self.alter_copy(&target, &crossed, |db| {
            assert_eq!(db.execute(
                "UPDATE daily_schedule_registration SET target_digest =
                     (SELECT max(target_digest) FROM daily_schedule_registration)
                 WHERE target_digest = (SELECT min(target_digest) FROM daily_schedule_registration)", [],
            ).unwrap(), 1);
        });
        reject(verify("recovery-validate", &crossed));
        let wrong_sensor = target.with_extension("wrong-sensor");
        self.alter_copy(&target, &wrong_sensor, |db| {
            assert_eq!(
                db.execute(
                    "UPDATE trigger_evaluation
                 SET cursor = CAST(json_set(CAST(cursor AS TEXT), '$.cut', 999) AS BLOB)
                 WHERE trigger_key LIKE 'ordered-capture-sensor:%' AND revision = 2",
                    [],
                )
                .unwrap(),
                1
            );
        });
        reject(verify("recovery-validate", &wrong_sensor));
        let wrong_format = target.with_extension("wrong-format");
        self.alter_copy(&target, &wrong_format, |db| {
            db.pragma_update(None, "user_version", 0).unwrap();
        });
        reject(verify("recovery-validate", &wrong_format));
        eprintln!(
            "ordered_restore inactive cut={cut} accepted_runs={} verified_landings={} activation_refused=true",
            commits.len(),
            capture.batches.len()
        );
        target
    }

    fn alter_copy(&self, source: &Path, target: &Path, change: impl FnOnce(&Connection)) {
        fs::copy(source, target).unwrap();
        assign_role(target, OPERATOR);
        let conn = Connection::open(target).unwrap();
        change(&conn);
    }
}
