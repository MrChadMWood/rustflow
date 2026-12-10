//! Compose the real held-resolution CLI with the held ordered sensor.
use super::*;
use flow_model::native_hold::{
    HeldResolutionAction, HeldResolutionRequest, HoldDetails, HoldReason,
};

const PEER: u32 = 3; // Distinct from the store operator and destination receipt reader.
const ACTOR: &str = "orders-hold-operator";
const REASON: &str = "wait-for-original-receipt";
const DENIED: &str = "HELD_RESOLUTION_DENIED";
const UNKNOWN: &str = "HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY";

pub(super) struct Audit<'a> {
    flow: &'a Path,
    root: &'a Path,
    native: &'a Path,
    deployment: &'a Deployment,
    hold: &'a HoldDetails,
    socket: PathBuf,
    config: PathBuf,
    grant: Value,
}

impl<'a> Audit<'a> {
    pub(super) fn new(
        flow: &'a Path,
        root: &'a Path,
        native: &'a Path,
        deployment: &'a Deployment,
        hold: &'a HoldDetails,
    ) -> Self {
        let directory = root.join("audit");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        assign_role(&directory, OPERATOR);
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o2710)).unwrap();
        let socket = directory.join("hold.sock");
        let summary = &hold.summary;
        assert_eq!(summary.reason, HoldReason::CancelledAfterAdmission);
        let id = &summary.invocation;
        assert_eq!(
            hold.writes,
            WriteSet::new(
                StableKey::new(&deployment.namespace).unwrap(),
                &[WriteScope::Resource(StableKey::new(TARGET).unwrap())],
            )
            .unwrap()
        );
        let grant = json!({
            "version":1, "socket":socket, "native_db":native, "peer_uid":PEER,
            "namespace":deployment.namespace, "incarnation":deployment.incarnation,
            "run":id.run, "revision":id.revision, "task":id.task,
            "writes":[{"kind":"resource", "name":TARGET}], "actor":ACTOR, "reason":REASON,
            "held_resolution": {
                "action":"keep_held", "hold_reason":"cancelled_after_admission",
                "attempt":summary.attempt, "epoch":summary.epoch, "hold_generation":summary.generation,
            },
        });
        Self {
            flow,
            root,
            native,
            deployment,
            hold,
            socket,
            grant,
            config: directory.join("owner.json"),
        }
    }

    fn command(&self, peer: u32) -> Command {
        let mut cmd = command_as(self.flow, self.root, Some(peer));
        cmd.arg("recovery");
        cmd
    }

    fn read(&self, action: &str, id: &InvocationId) -> Value {
        assert!(!self.socket.exists());
        json_reply(
            self.command(OPERATOR)
                .arg(action)
                .arg(self.native)
                .args([&id.run, &id.revision, &id.task])
                .arg("--json")
                .output()
                .unwrap(),
        )["data"]
            .clone()
    }

    fn exchange(&self, grant: &Value, role: u32, selector: &[&str; 8]) -> Output {
        write_config(&self.config, grant);
        assign_role(&self.config, OPERATOR);
        let mut server = self
            .command(OPERATOR)
            .arg("serve-held-resolution-once")
            .arg(&self.config)
            .arg("--json")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while !fs::symlink_metadata(&self.socket).is_ok_and(|m| m.mode() & 0o7777 == 0o660) {
            assert!(
                server.try_wait().unwrap().is_none(),
                "{:?}",
                server.wait_with_output()
            );
            assert!(
                Instant::now() < deadline,
                "held-resolution listener failed readiness"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let reply = self
            .command(role)
            .arg("record-held-resolution")
            .arg(&self.socket)
            .args(selector)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(
            json_reply(server.wait_with_output().unwrap())["data"],
            json!({"served":true})
        );
        assert!(!self.socket.exists());
        reply
    }

    fn selector(&self) -> [String; 8] {
        let summary = &self.hold.summary;
        let id = &summary.invocation;
        [
            OPERATOR.to_string(),
            self.deployment.namespace.clone(),
            self.deployment.incarnation.clone(),
            id.run.clone(),
            id.revision.clone(),
            id.task.clone(),
            summary.attempt.clone(),
            summary.generation.to_string(),
        ]
    }

    pub(super) fn keep_held(&self, original: &InvocationId) -> Value {
        let summary = &self.hold.summary;
        let id = &summary.invocation;
        let exact = self.selector();
        let selector = exact.each_ref().map(String::as_str);
        let refuse = |reply: Output, code: &str| {
            assert!(!reply.status.success(), "{reply:?}");
            let report: Value = serde_json::from_slice(&reply.stdout).unwrap();
            assert_eq!(report["error"]["code"], code, "{report}");
        };
        let view = self.read("hold", id);
        assert_eq!(
            view["record"],
            json!({
                "summary": {"invocation":id, "attempt":summary.attempt, "epoch":summary.epoch,
                    "generation":summary.generation.to_string(), "reason":{"kind":"cancelled_after_admission"}},
                "namespace":self.deployment.namespace, "scopes":self.grant["writes"],
            })
        );
        refuse(self.exchange(&self.grant, READER, &selector), DENIED);
        for (index, wrong) in [
            (2, "stale-incarnation"),
            (3, original.run.as_str()),
            (6, "wrong-attempt"),
            (7, "999"),
        ] {
            let mut crossed = selector;
            crossed[index] = wrong;
            refuse(self.exchange(&self.grant, PEER, &crossed), DENIED);
        }
        // Match the selector to an otherwise valid grant with incorrect
        // scopes; the native transaction must still refuse it.
        let mut wrong_grant = self.grant.clone();
        wrong_grant["writes"][0]["name"] = json!("other-resource");
        refuse(self.exchange(&wrong_grant, PEER, &selector), UNKNOWN);
        assert_eq!(
            self.read("held-resolutions", id),
            json!({"invocation":id,"records":[]})
        );

        let acknowledged = || {
            assert_eq!(
                json_reply(self.exchange(&self.grant, PEER, &selector))["data"],
                json!({"held_resolution_recorded":true})
            );
        };
        acknowledged();
        let read = SqliteTaskStore::open_read_only(self.native).unwrap();
        let [(decision, generation)] = read
            .lookup_held_resolutions(id)
            .unwrap()
            .try_into()
            .unwrap();
        assert!(generation > summary.generation);
        assert_eq!(
            decision,
            HeldResolutionRequest {
                authority: self.deployment.clone(),
                hold: self.hold.clone(),
                action: HeldResolutionAction::KeepHeld,
                actor: StableKey::new(ACTOR).unwrap(),
                reason: StableKey::new(REASON).unwrap(),
            }
        );
        let history = self.read("held-resolutions", id);
        assert_eq!(
            history,
            json!({"invocation":id, "records":[{
                "authority":self.deployment, "hold":view["record"], "action":"keep_held",
                "actor":ACTOR, "reason":REASON, "audit_generation":generation.to_string(),
            }]})
        );
        // A fresh listener may acknowledge an exact audit replay. The
        // stopped history, hold and exclusion remain the same.
        acknowledged();
        let mut conflicting = self.grant.clone();
        conflicting["actor"] = json!("different-operator");
        conflicting["reason"] = json!("different-review");
        refuse(self.exchange(&conflicting, PEER, &selector), UNKNOWN);
        assert_eq!(self.read("hold", id), view);
        assert_eq!(self.read("held-resolutions", id), history);
        assert_eq!(
            self.read("held-resolutions", original)["records"],
            json!([])
        );
        assert_eq!(self.read("release", id)["found"], false);
        history
    }

    pub(super) fn stopped_history(&self, history: &Value) {
        let id = &self.hold.summary.invocation;
        assert_eq!(self.read("held-resolutions", id), *history);
        assert_eq!(
            self.read("hold", id)["record"],
            history["records"][0]["hold"]
        );
    }

    pub(super) fn after_reconciliation(&self, history: &Value) {
        let id = &self.hold.summary.invocation;
        assert_eq!(self.read("hold", id)["found"], false);
        // The other audit action has never been recorded. Its old selector
        // still matches the owner grant, but the native hold is gone.
        let mut stale = self.grant.clone();
        stale["held_resolution"]["action"] = json!("abandon");
        let exact = self.selector();
        let reply = self.exchange(&stale, PEER, &exact.each_ref().map(String::as_str));
        assert!(!reply.status.success(), "{reply:?}");
        let report: Value = serde_json::from_slice(&reply.stdout).unwrap();
        assert_eq!(report["error"]["code"], UNKNOWN);
        assert_eq!(self.read("held-resolutions", id), *history);
    }
}
