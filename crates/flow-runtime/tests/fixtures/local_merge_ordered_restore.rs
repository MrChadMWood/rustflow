//! Source-built, passive restore of the exact settled ordered fixture.
use super::*;

pub(super) struct CheckedLanding {
    engine: PathBuf,
    profile: PathBuf,
    config: Value,
    receipt: Receipt,
    report: ArtifactRef,
    verdict: &'static str,
}

impl CheckedLanding {
    pub(super) const EVALUATION: &str = "scheduled-landing-quality";
    pub(super) const CORRECTION: &str = "scheduled-correction-quality";

    fn definition(expected: Option<&str>) -> Value {
        json!({
            "kind":flow_model::check::CONTRACT_KIND, "revision":"local-artifact-utf8-v1",
            "subjects":["payload"], "predicate":{
                "kind":"VALUE_EQUALS", "subject":"payload",
                "expected":{"tag":"text", "value":expected.unwrap_or("deliberately different from the accepted order")}
            }
        })
    }

    pub(super) fn pass_pin(
        subject: &flow_model::result_bundle::NativeMaterialization,
        evaluation_commit: &str,
        expected: Option<&str>,
    ) -> OrderedCapturePass {
        let definition: flow_model::check::CheckContract =
            serde_json::from_value(Self::definition(expected)).unwrap();
        let record = definition
            .record(Limits {
                bytes: 32 * 1024,
                depth: 12,
                nodes: 64,
                integer_digits: 20,
            })
            .unwrap();
        OrderedCapturePass {
            evaluation_commit: evaluation_commit.into(),
            slot: CheckSlot {
                contract: record["record_id"].as_str().unwrap().into(),
                subject_commit: subject.commit.clone(),
                subject: subject.check_subject(),
            },
        }
    }

    pub(super) fn accept(
        engine: &Path,
        native: &Path,
        cas: &Path,
        subject: &flow_model::result_bundle::NativeMaterialization,
        expected: Option<&str>,
    ) -> Self {
        Self::accept_at(engine, native, cas, subject, Self::EVALUATION, expected)
    }

    pub(super) fn accept_at(
        engine: &Path,
        native: &Path,
        cas: &Path,
        subject: &flow_model::result_bundle::NativeMaterialization,
        evaluation: &str,
        expected: Option<&str>,
    ) -> Self {
        let workspace = native.parent().unwrap();
        let install = workspace.join(format!("checked-operator-{evaluation}"));
        let bin = install.join("flow_sdk/_bin");
        fs::create_dir_all(bin.join(".check")).unwrap();
        let named = bin.join("flow-local");
        fs::copy(engine, &named).unwrap();
        let profile = bin.join(".check/reference.json");
        let detail = json_reply(
            command_as(engine, workspace, Some(OPERATOR))
                .arg("__catalog_check_sqlite")
                .arg(native)
                .args([&subject.commit, &subject.id, evaluation])
                .output()
                .unwrap(),
        );
        let config = json!({
            "version":1, "name":"quality", "owner_uid":OPERATOR,
            "native_db":native, "artifact_root":cas,
            "asset":detail["stock_capture"]["asset"], "producer":detail["stock_capture"]["producer"],
            "subject":detail["subject"], "evaluation_commit":evaluation,
            "definition":Self::definition(expected),
            "report_output":{
                "asset":"ordered-quality-report",
                "binding":format!("asset_binding:{}", blob_digest(b"ordered-quality-report")),
                "coordinate":format!("asset_coordinate:{}", blob_digest(b"ordered-quality-report"))
            }
        });
        write_config(&profile, &config);
        fs::set_permissions(bin.join(".check"), fs::Permissions::from_mode(0o700)).unwrap();
        assign_tree(&install, OPERATOR);
        let reply = json_reply(Self::evaluate(&named, workspace));
        let receipt: Receipt = serde_json::from_value(reply["receipt"].clone()).unwrap();
        let report = SqliteTaskStore::open_read_only(native)
            .unwrap()
            .materializations(evaluation)
            .unwrap()
            .remove(0)
            .artifact;
        let checked = Self {
            engine: named,
            profile,
            config,
            receipt,
            report,
            verdict: if expected.is_some() { "PASS" } else { "FAIL" },
        };
        checked.inspect(native, true);
        checked
    }

    fn evaluate(engine: &Path, workspace: &Path) -> Output {
        command_as(engine, workspace, Some(OPERATOR))
            .args(["check", "evaluate", "quality"])
            .output()
            .unwrap()
    }

    pub(super) fn verify_catalog_check(
        &self,
        point: &Value,
        checked: &flow_model::result_bundle::NativeMaterialization,
    ) {
        assert_eq!(point["subject_commit"], checked.commit);
        assert_eq!(point["subject"], json!(checked.check_subject()));
        assert_eq!(point["evaluation_commit"], self.receipt.completion.commit);
        assert_eq!(
            point["evaluator"],
            json!(self.receipt.completion.fence.invocation)
        );
        assert_eq!(point["outcome_digest"], self.receipt.completion.outcome);
        assert_eq!(point["report_digest"], self.report.blob_digest());
        assert_eq!(point["verdict"], self.verdict);
    }

    pub(super) fn verify_after_ordered_binding(&self, native: &Path) {
        let workspace = native.parent().unwrap();
        let mut another = self.config.clone();
        another["evaluation_commit"] = json!("new-evaluation");
        write_config(&self.profile, &another);
        refused(
            Self::evaluate(&self.engine, workspace),
            "CHECK_OPERATOR_UNCONFIRMED",
        );
        write_config(&self.profile, &self.config);
        assert_eq!(
            json_reply(Self::evaluate(&self.engine, workspace))["receipt"],
            json!(self.receipt)
        );
    }

    pub(super) fn inspect(&self, db: &Path, ok: bool) {
        let output = command_as(&self.engine, db.parent().unwrap(), Some(OPERATOR))
            .arg("__catalog_check_sqlite")
            .arg(db)
            .args([
                self.config["producer"]["completion"]["commit"]
                    .as_str()
                    .unwrap(),
                self.config["subject"]["materialization_id"]
                    .as_str()
                    .unwrap(),
                &self.receipt.completion.commit,
            ])
            .output()
            .unwrap();
        if !ok {
            refused(output, "CATALOG_SOURCE_FAILED");
            return;
        }
        let detail = json_reply(output);
        assert_eq!(detail["capture_evaluation_state"], "ACCEPTED");
        assert_eq!(detail["checks"][0]["verdict"], self.verdict);
        assert_eq!(
            detail["evaluation_attempt"]["id"],
            self.receipt.completion.fence.attempt
        );
        assert_eq!(
            detail["evaluation_materializations"][0]["artifact"],
            self.report.to_value()
        );
    }
}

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

    pub(super) fn pinned(&self, action: &str, db: &Path) -> Command {
        let mut cmd = self.command(action, db);
        cmd.args(["--expect-incarnation", &self.deployment.incarnation]);
        cmd
    }

    pub(super) fn repair_landing(&self, batch: &AcceptedCaptureBatch, backup: &Path) -> Output {
        let [landing] = batch.materializations.as_slice() else {
            panic!("expected one capture landing")
        };
        let workspace = self.native.parent().unwrap();
        command_as(self.engine, workspace, Some(OPERATOR))
            .args(["capture", "repair-landing"])
            .arg(workspace)
            .arg(backup)
            .arg(&batch.capture.source)
            .arg(batch.capture.revision().unwrap().to_string())
            .args([&batch.commit, &landing.id])
            .output()
            .unwrap()
    }

    pub(super) fn reject_deactivation(&self) {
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
        members: &[&Singleton],
        checked: Option<&CheckedLanding>,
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
        if let Some(checked) = checked {
            checked.inspect(self.native, true);
            let report_path = self
                .cas
                .join(checked.report.workspace_id())
                .join(checked.report.local_blob_name().unwrap());
            let offline = self.native.with_file_name("offline-check-report");
            fs::rename(&report_path, &offline).unwrap();
            reject(copy());
            assert!(!target.exists());
            checked.inspect(self.native, true); // Metadata inspection needs no CAS.
            checked.verify_after_ordered_binding(self.native);
            fs::rename(&offline, &report_path).unwrap();
        }
        let original = SqliteTaskStore::open_read_only(self.native).unwrap();
        let capture = original.capture_batches(source, cut, 0, 8).unwrap();
        assert_eq!(capture.batches.len(), 2);
        assert_eq!(original.checkpoint(source).unwrap().revision, cut);
        let selected = checked.map_or(&capture.batches[1], |checked| {
            capture
                .batches
                .iter()
                .find(|batch| checked.config["producer"]["completion"]["commit"] == batch.commit)
                .unwrap()
        });
        let input = &selected.materializations[0].artifact;
        let blob = self
            .cas
            .join(input.workspace_id())
            .join(input.local_blob_name().unwrap());
        let offline = self.native.with_file_name("offline-orders-artifact");
        fs::rename(&blob, &offline).unwrap();
        reject(copy());
        assert!(!target.exists());
        let original_bytes = native_bytes(self.native);
        assign_role(self.cas, READER);
        refused(
            self.repair_landing(selected, &offline),
            "local artifacts require",
        );
        assign_role(self.cas, OPERATOR);
        assert!(!blob.exists());
        let wrong = vec![b'x'; input.byte_count() as usize];
        fs::write(&blob, &wrong).unwrap();
        assign_role(&blob, OPERATOR);
        fs::set_permissions(&blob, fs::Permissions::from_mode(0o400)).unwrap();
        refused(
            self.repair_landing(selected, &offline),
            "local artifacts require",
        );
        assert_eq!(fs::read(&blob).unwrap(), wrong);
        fs::remove_file(&blob).unwrap();
        let db_mode = fs::metadata(self.native).unwrap().permissions();
        fs::set_permissions(self.native, fs::Permissions::from_mode(0o400)).unwrap();
        let repaired = json_reply(self.repair_landing(selected, &offline));
        fs::set_permissions(self.native, db_mode).unwrap();
        assert_eq!(
            repaired,
            json!({
                "version":1, "source":source, "revision":selected.capture.revision().unwrap(),
                "commit":selected.commit, "materialization":selected.materializations[0].id,
                "artifact":input.to_value(),
            })
        );
        assert_eq!(fs::read(&blob).unwrap(), fs::read(&offline).unwrap());
        assert!(native_bytes(self.native) == original_bytes);
        assert_eq!(json_reply(copy()), inactive);
        assert_eq!(status(&target), inactive);
        refused(copy(), "run requires a fresh private database path");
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
        assert!(matches!(
            SqliteTaskStore::open(&target)
                .unwrap()
                .register_worker("restore-probe"),
            Err(flow_store::native_task::CommandError::Rejected(
                flow_model::native_task::Rejection::Inactive
            ))
        ));
        assert_eq!(status(&target), inactive);
        assert_eq!(status(self.native), inactive);
        if let Some(checked) = checked {
            checked.inspect(&target, true);
            let report_path = self
                .cas
                .join(checked.report.workspace_id())
                .join(checked.report.local_blob_name().unwrap());
            let offline = target.with_extension("offline-report");
            let mode = fs::metadata(&report_path).unwrap().permissions();
            fs::rename(&report_path, &offline).unwrap();
            fs::write(
                &report_path,
                vec![b'x'; checked.report.byte_count() as usize],
            )
            .unwrap();
            assign_role(&report_path, OPERATOR);
            fs::set_permissions(&report_path, mode).unwrap();
            reject(verify("recovery-validate", &target));
            fs::rename(&offline, &report_path).unwrap();
            assert_eq!(json_reply(verify("recovery-validate", &target)), inactive);
            let crossed = target.with_extension("crossed-check");
            self.alter_copy(&target, &crossed, |db| {
                assert_eq!(
                    db.execute(
                        "UPDATE ordered_capture_scope SET check_pin = ?1",
                        [blob_digest(b"crossed approval")],
                    )
                    .unwrap(),
                    1
                );
            });
            reject(verify("recovery-validate", &crossed));
            checked.inspect(&crossed, false);
            let missing = target.with_extension("missing-check");
            self.alter_copy(&target, &missing, |db| {
                assert_eq!(
                    db.execute(
                        "DELETE FROM outcome_outbox WHERE commit_id = ?1",
                        [CheckedLanding::EVALUATION],
                    )
                    .unwrap(),
                    1
                );
                db.pragma_update(None, "foreign_keys", true).unwrap();
                assert!(
                    db.execute(
                        "DELETE FROM accepted WHERE commit_id = ?1",
                        [CheckedLanding::EVALUATION]
                    )
                    .is_err()
                );
                db.pragma_update(None, "foreign_keys", false).unwrap();
                assert_eq!(
                    db.execute(
                        "DELETE FROM accepted WHERE commit_id = ?1",
                        [CheckedLanding::EVALUATION]
                    )
                    .unwrap(),
                    1
                );
            });
            reject(verify("recovery-validate", &missing));
            checked.inspect(&missing, false);

            if checked.verdict == "PASS" {
                // Substitute the genuine evidence-only policy and strip the
                // PASS commitment from the recipe. The existing request must
                // still reconstruct as PASS-gated or be refused.
                let downgraded = target.with_extension("downgraded");
                self.alter_copy(&target, &downgraded, |db| {
                    let pin: String = db
                        .query_row(
                            "SELECT i.required_outputs FROM invocation i
                         JOIN accepted a USING (run, revision, task) WHERE a.commit_id = ?1",
                            [CheckedLanding::EVALUATION],
                            |row| row.get(0),
                        )
                        .unwrap();
                    let ungated = blob_digest(
                        &serde_json::to_vec(&(
                            "rustflow/ordered-scope-capture-check/v1",
                            pin,
                            &checked.receipt,
                        ))
                        .unwrap(),
                    );
                    assert_eq!(
                        db.execute("UPDATE ordered_capture_scope SET check_pin = ?1", [ungated],)
                            .unwrap(),
                        1
                    );
                    assert_eq!(db.execute(
                        "UPDATE invocation SET gated_recipe = json_remove(gated_recipe, '$[1].pass')
                         WHERE (run,revision,task) = (?1,?2,?3)
                           AND json_type(gated_recipe, '$[1].pass') = 'text'",
                        params![members[0].id.run, members[0].id.revision, members[0].id.task],
                    ).unwrap(), 1);
                });
                checked.inspect(&downgraded, true); // Same exact check, wrong admission.
                reject(verify("recovery-validate", &downgraded));
            }
        }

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
                 WHERE trigger_key LIKE 'ordered-capture-sensor:%' AND revision = ?1",
                    [members.len() as i64],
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

    pub(super) fn alter_copy(
        &self,
        source: &Path,
        target: &Path,
        change: impl FnOnce(&Connection),
    ) {
        fs::copy(source, target).unwrap();
        assign_role(target, OPERATOR);
        let conn = Connection::open(target).unwrap();
        change(&conn);
    }
}

pub(super) fn native_bytes(db: &Path) -> (Vec<u8>, Vec<u8>) {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    (
        fs::read(db).unwrap(),
        fs::read(wal).unwrap_or_else(|error| {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            Vec::new()
        }),
    )
}
