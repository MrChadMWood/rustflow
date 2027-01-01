//! What started a run, read from its stored run context (`run.context`,
//! design 2.2): the one reading of the context that lineage, the catalog
//! and history share, general by kind.
//!
//! The context is canonical JSON the engine wrote when it created the
//! request (the schedule evaluation for ticks; each kind writes its own). Fields
//! read here: `automation`, `kind`, `key`, `scheduled_at`, `interval:
//! {start, end}` (a tick), `upstream: {flow, run, outcome}` (a run
//! condition) and, for a sensor's evaluator run, `cursor_revision`. A
//! field a kind does not write is absent. A context without `automation`
//! (a manual run's `--param` context) started no automation.
//!
//! An evaluator run is recognised as the kinds that run one recognise it: a
//! sensor's has an `eval-N` key ([`super::sensor::is_evaluator_key`]); a
//! recovery evaluator's every run is one (`hold-` keys,
//! [`super::recovery::KEY_PREFIX`]): neither is work a request asked for.

use serde_json::{Value as Json, json};

/// Why a run started, when an automation started it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedBy {
    pub automation: String,
    /// `schedule`, `sensor`, `condition`, `backfill` or `recovery`.
    pub kind: String,
    pub key: Option<String>,
    /// RFC 3339: the tick a schedule or backfill member stands for.
    pub scheduled_at: Option<String>,
    /// RFC 3339 bounds of a tick's interval (`start` is absent for a first
    /// tick).
    pub interval_start: Option<String>,
    pub interval_end: Option<String>,
    /// The upstream run of a run condition.
    pub upstream_run: Option<String>,
    pub upstream_flow: Option<String>,
    /// The schedule a backfill member's tick follows.
    pub schedule: Option<String>,
    /// The run is a sensor's evaluation, not work it requested.
    pub evaluation: bool,
}

impl StartedBy {
    /// What `context` says started the run; `None` for a run no automation
    /// started (no context, an unreadable one, or one without
    /// `automation`).
    pub fn of(context: Option<&str>) -> Option<Self> {
        let parsed: Json = serde_json::from_str(context?).ok()?;
        let text = |value: &Json| value.as_str().map(str::to_owned);
        Some(Self {
            automation: text(&parsed["automation"])?,
            kind: text(&parsed["kind"])?,
            key: text(&parsed["key"]),
            scheduled_at: text(&parsed["scheduled_at"]),
            interval_start: text(&parsed["interval"]["start"]),
            interval_end: text(&parsed["interval"]["end"]),
            upstream_run: text(&parsed["upstream"]["run"]),
            upstream_flow: text(&parsed["upstream"]["flow"]),
            schedule: text(&parsed["schedule"]),
            evaluation: Self::evaluation(&parsed),
        })
    }

    /// Whether a parsed context is an evaluator run's.
    fn evaluation(context: &Json) -> bool {
        let key = context["key"].as_str();
        match context["kind"].as_str() {
            Some("sensor") => key.is_some_and(super::sensor::is_evaluator_key),
            Some("recovery") => key.is_some_and(|key| key.starts_with(super::recovery::KEY_PREFIX)),
            _ => false,
        }
    }

    /// The nominal interval of a tick: `(start, end)`, where `start` falls
    /// back to the tick itself for a first tick. `None` when the run stands
    /// for no tick.
    pub fn nominal(&self) -> Option<(String, Option<String>)> {
        let end = self
            .interval_end
            .clone()
            .or_else(|| self.scheduled_at.clone())?;
        Some(match &self.interval_start {
            Some(start) => (start.clone(), Some(end)),
            None => (end, None),
        })
    }

    /// The public summary: `{automation, kind, key, scheduled_at,
    /// interval, upstream_run, schedule, evaluation}`, absent fields
    /// `null`.
    pub fn json(&self) -> Json {
        json!({
            "automation": self.automation,
            "kind": self.kind,
            "key": self.key,
            "scheduled_at": self.scheduled_at,
            "interval": match (&self.interval_start, &self.interval_end) {
                (None, None) => Json::Null,
                (start, end) => json!({"start": start, "end": end}),
            },
            "upstream_run": self.upstream_run,
            "schedule": self.schedule,
            "evaluation": self.evaluation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tick_context_names_its_automation_and_interval() {
        let context = r#"{"automation":"nightly","civil":{"rule":"exact"},"interval":{"end":"2026-12-25T02:00:00Z","start":"2026-12-24T02:00:00Z"},"key":"20261225T020000Z","kind":"schedule","scheduled_at":"2026-12-25T02:00:00Z"}"#;
        let started = StartedBy::of(Some(context)).unwrap();
        assert_eq!(started.automation, "nightly");
        assert_eq!(started.kind, "schedule");
        assert_eq!(started.key.as_deref(), Some("20261225T020000Z"));
        assert_eq!(
            started.nominal(),
            Some((
                "2026-12-24T02:00:00Z".into(),
                Some("2026-12-25T02:00:00Z".into())
            ))
        );
        assert!(!started.evaluation);
        // A first tick has no start: its nominal start is the tick.
        let first = r#"{"automation":"n","interval":{"end":"2026-12-25T02:00:00Z","start":null},"key":"k","kind":"schedule","scheduled_at":"2026-12-25T02:00:00Z"}"#;
        assert_eq!(
            StartedBy::of(Some(first)).unwrap().nominal(),
            Some(("2026-12-25T02:00:00Z".into(), None))
        );
    }

    #[test]
    fn manual_and_evaluator_contexts() {
        assert_eq!(StartedBy::of(None), None);
        assert_eq!(StartedBy::of(Some(r#"{"params":{"a":"1"}}"#)), None);
        assert_eq!(StartedBy::of(Some("not json")), None);
        let eval = super::super::sensor::evaluator_context("files", 4, Some(r#"{"at":1}"#), 3);
        let started = StartedBy::of(Some(&eval)).unwrap();
        assert!(started.evaluation);
        assert_eq!(started.key.as_deref(), Some("eval-4"));
        assert_eq!(started.nominal(), None);
        // The work a sensor requested is not an evaluation.
        let requested =
            super::super::sensor::request_context("files", "f-1", &json!({"path": "a"}), None)
                .unwrap();
        let started = StartedBy::of(Some(&requested)).unwrap();
        assert!(!started.evaluation);
        assert_eq!(
            (started.kind.as_str(), started.key.as_deref()),
            ("sensor", Some("f-1"))
        );
        // A recovery evaluator's run judges one hold: an evaluation.
        let key = super::super::recovery::hold_key("etl-1", "load", 2);
        let recovery = json!({"automation": "heal", "kind": "recovery", "key": key,
            "hold": {"run": "etl-1", "task": "load", "epoch": 2}})
        .to_string();
        let started = StartedBy::of(Some(&recovery)).unwrap();
        assert!(started.evaluation);
        assert_eq!(started.nominal(), None);
        let condition = r#"{"automation":"load","key":"extract:1","kind":"condition","upstream":{"flow":"extract","outcome":"succeeded","run":"extract-1"}}"#;
        let started = StartedBy::of(Some(condition)).unwrap();
        assert_eq!(started.upstream_run.as_deref(), Some("extract-1"));
        assert_eq!(started.json()["upstream_run"], "extract-1");
    }

    #[test]
    fn a_backfill_member_names_its_campaign_and_schedule() {
        use crate::automation::admit::{OnFailure, Order};
        use crate::automation::backfill::{Definition, Pinned, Reprocess, context};
        let definition = Definition {
            flow: "orders".into(),
            pinned: Pinned::Keys { count: 1 },
            reprocess: Reprocess::Missing,
            order: Order::Any,
            on_failure: OnFailure::Skip,
            max_active: 1,
            batch: 1,
            schedule: Some("hourly".into()),
            prior: Vec::new(),
            started_by: "operator".into(),
            spec_digest: "d".into(),
            exclude: Vec::new(),
            interval_keys: false,
        };
        let member = context("q4-fix", &definition, "20261225T020000Z", None);
        let started = StartedBy::of(Some(&member)).unwrap();
        assert_eq!(
            (started.automation.as_str(), started.kind.as_str()),
            ("q4-fix", "backfill")
        );
        assert_eq!(started.key.as_deref(), Some("20261225T020000Z"));
        assert_eq!(started.json()["schedule"], "hourly");
        // A keys member stands for no tick.
        assert_eq!(started.nominal(), None);
    }
}
