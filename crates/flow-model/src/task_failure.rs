//! Bounded worker testimony, never exception text or native validation authority.
use crate::json::{FieldRead, indexed_matches as read_equals};
use crate::{Error, worker};
use serde_json::{Value, json};
use std::borrow::Cow;

pub const EXCEPTION_TYPES: &[&str] = &[
    "AssertionError",
    "AttributeError",
    "ImportError",
    "IndexError",
    "KeyError",
    "NameError",
    "OSError",
    "RuntimeError",
    "TypeError",
    "ValueError",
    "ZeroDivisionError",
    "USER_EXCEPTION",
];

pub struct TaskFailureDiagnostic<'a> {
    kind: &'static str,
    exception_type: Option<&'static str>,
    captured_source_id: Option<Cow<'a, str>>,
    source_line: Option<u32>,
}

impl<'a> TaskFailureDiagnostic<'a> {
    /// Validate borrowed metadata before digest/canonicalization or persistence.
    pub fn parse(fields: &'a Value) -> Result<Option<Self>, Error> {
        Self::parse_read(FieldRead::Value(fields))
    }

    pub fn parse_read(fields: FieldRead<'a>) -> Result<Option<Self>, Error> {
        let Some(raw) = fields.member("failure")? else {
            return Ok(None);
        };
        if !read_equals(
            fields.member("outcome")?,
            &json!({"tag":"text","value":"FAILED"}),
        )? {
            return Err(Error("INVALID_TASK_FAILURE"));
        }
        exact_read(raw, &["tag", "entries"])?;
        if !read_equals(raw.member("tag")?, &json!("map"))? {
            return Err(Error("INVALID_TASK_FAILURE"));
        }
        let data = required(raw.member("entries")?)?;
        exact_read(
            data,
            &[
                "kind",
                "exception_type",
                "captured_source_id",
                "source_line",
            ],
        )?;
        let kind_text =
            required(data.path(&["kind", "value"])?)?.text(Error("INVALID_TASK_FAILURE"))?;
        let kind = match kind_text.as_ref() {
            "USER_EXCEPTION" => "USER_EXCEPTION",
            "TASK_CONTRACT_FAILURE" => "TASK_CONTRACT_FAILURE",
            "PRIVATE_EXCEPTION_SUPPRESSED" => "PRIVATE_EXCEPTION_SUPPRESSED",
            _ => return Err(Error("INVALID_TASK_FAILURE")),
        };
        if !read_equals(data.member("kind")?, &json!({"tag":"text","value":kind}))? {
            return Err(Error("INVALID_TASK_FAILURE"));
        }
        if kind != "USER_EXCEPTION" {
            for field in ["exception_type", "captured_source_id", "source_line"] {
                if !read_equals(data.member(field)?, &json!({"tag":"null"}))? {
                    return Err(Error("INVALID_TASK_FAILURE"));
                }
            }
            return Ok(Some(Self {
                kind,
                exception_type: None,
                captured_source_id: None,
                source_line: None,
            }));
        }
        let mut exception_type = None;
        for name in EXCEPTION_TYPES {
            if read_equals(
                data.member("exception_type")?,
                &json!({"tag":"text","value":name}),
            )? {
                exception_type = Some(*name);
                break;
            }
        }
        let exception_type = exception_type.ok_or(Error("INVALID_TASK_FAILURE"))?;
        let source = required(data.member("captured_source_id")?)?;
        exact_read(source, &["tag", "value"])?;
        let source_id = required(source.member("value")?)?.text(Error("INVALID_TASK_FAILURE"))?;
        if !read_equals(source.member("tag")?, &json!("text"))? {
            return Err(Error("INVALID_TASK_FAILURE"));
        }
        crate::asset::content_ref(&source_id, "source_snapshot")?;
        let line = required(data.member("source_line")?)?;
        exact_read(line, &["tag", "decimal"])?;
        if !read_equals(line.member("tag")?, &json!("int"))? {
            return Err(Error("INVALID_TASK_FAILURE"));
        }
        let source_line = worker::unsigned(
            &required(line.member("decimal")?)?.text(Error("INVALID_TASK_FAILURE"))?,
        )?;
        let source_line = u32::try_from(source_line)
            .ok()
            .filter(|line| *line > 0)
            .ok_or(Error("INVALID_TASK_FAILURE"))?;
        Ok(Some(Self {
            kind,
            exception_type: Some(exception_type),
            captured_source_id: Some(source_id),
            source_line: Some(source_line),
        }))
    }

    pub fn validate_context(
        fields: &'a Value,
        source_id: &str,
        private: bool,
        provider: bool,
    ) -> Result<(), Error> {
        Self::validate_context_read(FieldRead::Value(fields), source_id, private, provider)
    }

    pub fn validate_context_read(
        fields: FieldRead<'a>,
        source_id: &str,
        private: bool,
        provider: bool,
    ) -> Result<(), Error> {
        let Some(failure) = Self::parse_read(fields)? else {
            return Ok(());
        };
        if provider {
            return Err(Error("UNSUPPORTED_TASK_FAILURE"));
        }
        if private && failure.kind != "PRIVATE_EXCEPTION_SUPPRESSED" {
            return Err(Error("PRIVATE_TASK_FAILURE_REFUSED"));
        }
        if failure
            .captured_source_id
            .as_deref()
            .is_some_and(|id| id != source_id)
        {
            return Err(Error("TASK_FAILURE_SOURCE_MISMATCH"));
        }
        Ok(())
    }

    pub fn kind(&self) -> &'static str {
        self.kind
    }

    pub fn projection(&self, module: &str) -> Value {
        json!({"authority":"WORKER_REPORTED","kind":self.kind,"exception_type":self.exception_type,
            "captured_source_id":self.captured_source_id,"module":module,"module_line":self.source_line,
            "coordinate_scope":"CALLABLE_MODULE_WITHIN_CAPTURED_SOURCE","exception_text":"NOT_RETAINED"})
    }
}

fn required(read: Option<FieldRead<'_>>) -> Result<FieldRead<'_>, Error> {
    read.ok_or(Error("INVALID_TASK_FAILURE"))
}
fn exact_read(read: FieldRead<'_>, fields: &[&str]) -> Result<(), Error> {
    if read.object_len()?.is_none() {
        return Err(Error("INVALID_TASK_FAILURE"));
    }
    read.exact_fields(fields)
}
