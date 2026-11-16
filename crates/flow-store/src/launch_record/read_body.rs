//! Complete Source observations and fixed launch DATA, never a candidate tree.
use super::*;
use flow_model::json::StructuralField;

const CORRUPT: Error = Error("CORRUPT_STORE");
const COUNT: usize = 30;
const PROCESS_FIELDS: [&str; 5] = ["pid", "start_ticks", "boot_id", "containment", "channel_id"];

fn paths() -> [&'static [&'static str]; COUNT] {
    [
        &[],
        &["launch_id"],
        &["state"],
        &["request_digest"],
        &["profile_id"],
        &["incarnation"],
        &["owner_generation"],
        &["source_invocation_origin"],
        &["admission_command_id"],
        &["process"],
        &["process", "pid"],
        &["process", "start_ticks"],
        &["process", "boot_id"],
        &["process", "containment"],
        &["process", "channel_id"],
        &["observed_exit"],
        &["observed_exit", "process"],
        &["observed_exit", "process", "pid"],
        &["observed_exit", "process", "start_ticks"],
        &["observed_exit", "process", "boot_id"],
        &["observed_exit", "process", "containment"],
        &["observed_exit", "process", "channel_id"],
        &["observed_exit", "exit_code"],
        &["observed_exit", "signal"],
        &["committed_sequence"],
        &[
            "source_invocation_origin",
            source_invocations::ORIGIN_FIELDS[0],
        ],
        &[
            "source_invocation_origin",
            source_invocations::ORIGIN_FIELDS[1],
        ],
        &[
            "source_invocation_origin",
            source_invocations::ORIGIN_FIELDS[2],
        ],
        &[
            "source_invocation_origin",
            source_invocations::ORIGIN_FIELDS[3],
        ],
        &[
            "source_invocation_origin",
            source_invocations::ORIGIN_FIELDS[4],
        ],
    ]
}

pub(super) struct Observed {
    fields: [StructuralField; COUNT],
}

impl Observed {
    pub(super) fn inspect(bytes: &[u8], limits: flow_model::Limits) -> Result<Self, Error> {
        let (_, fields) =
            json::inspect_object_paths(bytes, limits, paths()).map_err(|_| CORRUPT)?;
        Ok(Self { fields })
    }

    fn text(&self, index: usize) -> Option<&str> {
        match &self.fields[index] {
            StructuralField::Text(value) => Some(value),
            _ => None,
        }
    }

    fn present(&self, index: usize) -> bool {
        !matches!(self.fields[index], StructuralField::Missing)
    }

    fn take_text(&mut self, index: usize) -> Result<String, Error> {
        match std::mem::replace(&mut self.fields[index], StructuralField::Missing) {
            StructuralField::Text(value) => Ok(value),
            _ => Err(CORRUPT),
        }
    }

    fn process(&mut self, container: usize, first: usize) -> Result<Value, Error> {
        if self.fields[container] != StructuralField::Object(PROCESS_FIELDS.len()) {
            return Err(CORRUPT);
        }
        let mut fields = serde_json::Map::new();
        for (offset, name) in PROCESS_FIELDS.into_iter().enumerate() {
            fields.insert(
                name.to_owned(),
                Value::String(self.take_text(first + offset)?),
            );
        }
        Ok(Value::Object(fields))
    }

    pub(super) fn matches_id(&self, id: &str) -> bool {
        self.text(1) == Some(id)
    }

    pub(super) fn state(&self) -> Result<String, Error> {
        self.text(2).map(str::to_owned).ok_or(CORRUPT)
    }

    pub(super) fn validate(
        mut self,
        owner: &OwnerStamp,
        request: &str,
        state: &str,
        sequence: i64,
        bytes: &[u8],
        profile: &OperationalProfile,
    ) -> Result<Parts, Error> {
        // Preserve optional-admission validation before state-dependent closure.
        let admission_present = self.present(8);
        if admission_present
            && !self
                .text(8)
                .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(CORRUPT);
        }
        let origin_present = self.present(7);
        let required: &[usize] = match state {
            "INTENT" => &[1, 2, 3, 4, 5, 6],
            "REGISTERED" | "PERMITTED" => &[1, 2, 3, 4, 5, 6, 9],
            "QUIESCENT" => &[1, 2, 3, 4, 5, 6, 9, 15, 24],
            _ => return Err(CORRUPT),
        };
        if self.fields[0]
            != StructuralField::Object(
                required.len() + usize::from(origin_present) + usize::from(admission_present),
            )
            || required.iter().any(|&index| !self.present(index))
        {
            return Err(CORRUPT);
        }
        if !self
            .text(1)
            .is_some_and(|id| identity::is_event_id("command", id))
            || self.text(2) != Some(state)
            || self.text(3) != Some(request)
            || self.text(4) != Some(profile.profile_id.as_str())
            || self.text(5) != Some(owner.incarnation.as_str())
            || self.text(6) != Some(owner.generation.to_string().as_str())
            || !request.strip_prefix("sha256:").is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(CORRUPT);
        }
        let process = if state != "INTENT" {
            let process = self.process(9, 10)?;
            validate_process(&process).map_err(|_| CORRUPT)?;
            Some(process)
        } else {
            None
        };
        let exit = if state == "QUIESCENT" {
            if self.text(24) != Some(sequence.to_string().as_str())
                || self.fields[15] != StructuralField::Object(3)
            {
                return Err(CORRUPT);
            }
            let exit_process = self.process(16, 17)?;
            if Some(&exit_process) != process.as_ref() {
                return Err(CORRUPT);
            }
            let integer = |index: usize| -> Result<Option<i32>, Error> {
                match self.fields[index] {
                    StructuralField::Null => Ok(None),
                    StructuralField::Integer(value) => {
                        i32::try_from(value).map(Some).map_err(|_| CORRUPT)
                    }
                    _ => Err(CORRUPT),
                }
            };
            let code = integer(22)?;
            let signal = integer(23)?;
            validate_exit(code, signal).map_err(|_| CORRUPT)?;
            Some(object!({"process":exit_process,"exit_code":code,"signal":signal}))
        } else {
            None
        };
        // The old encoder cannot add size/depth/nodes after this same complete
        // Source parse. Preserve late canonical rejection and its phase marker.
        #[cfg(test)]
        CANONICAL_BODY_CHECKS.with(|checks| checks.set(checks.get() + 1));
        json::validate_canonical(bytes, profile.limits).map_err(|_| CORRUPT)?;
        let origin = Origin {
            shape: std::mem::replace(&mut self.fields[7], StructuralField::Missing),
            fields: std::array::from_fn(|index| {
                std::mem::replace(&mut self.fields[25 + index], StructuralField::Missing)
            }),
        };
        Ok(Parts {
            launch_id: self.take_text(1)?,
            state: self.take_text(2)?,
            request_digest: self.take_text(3)?,
            profile_id: self.take_text(4)?,
            incarnation: self.take_text(5)?,
            generation: self.take_text(6)?,
            admission: if admission_present {
                Some(self.take_text(8)?)
            } else {
                None
            },
            process,
            exit,
            committed: if state == "QUIESCENT" {
                Some(self.take_text(24)?)
            } else {
                None
            },
            origin,
        })
    }
}

struct Origin {
    shape: StructuralField,
    fields: [StructuralField; 5],
}

impl Origin {
    fn matches(&self, expected: &Value) -> bool {
        if expected.is_null() {
            return self.shape == StructuralField::Null;
        }
        let Some(expected) = expected.as_object() else {
            return false;
        };
        self.shape == StructuralField::Object(source_invocations::ORIGIN_FIELDS.len())
            && expected.len() == source_invocations::ORIGIN_FIELDS.len()
            && source_invocations::ORIGIN_FIELDS.iter().zip(&self.fields).all(|(name, actual)| {
                matches!(actual, StructuralField::Text(value) if expected.get(*name).and_then(Value::as_str) == Some(value.as_str()))
            })
    }
}

/// Fixed validated launch fields. The origin remains candidate DATA until the
/// parent's original native lookup; no half-body Value or lazy parse escapes.
pub(super) struct Parts {
    launch_id: String,
    state: String,
    request_digest: String,
    profile_id: String,
    incarnation: String,
    generation: String,
    admission: Option<String>,
    process: Option<Value>,
    exit: Option<Value>,
    committed: Option<String>,
    origin: Origin,
}

impl Parts {
    pub(super) fn origin_present(&self) -> bool {
        self.origin.shape != StructuralField::Missing
    }
    pub(super) fn origin_matches(&self, expected: &Value) -> bool {
        self.origin.matches(expected)
    }

    pub(super) fn into_body(self, verified_origin: Option<Value>) -> Value {
        // Discard observed origin strings, not an original candidate tree. The
        // independently computed equal origin supplies exactly the same DATA.
        drop(self.origin);
        let mut body = serde_json::Map::new();
        for (name, value) in [
            ("launch_id", self.launch_id),
            ("state", self.state),
            ("request_digest", self.request_digest),
            ("profile_id", self.profile_id),
            ("incarnation", self.incarnation),
            ("owner_generation", self.generation),
        ] {
            body.insert(name.to_owned(), Value::String(value));
        }
        if let Some(origin) = verified_origin {
            body.insert("source_invocation_origin".into(), origin);
        }
        if let Some(value) = self.admission {
            body.insert("admission_command_id".into(), Value::String(value));
        }
        if let Some(value) = self.process {
            body.insert("process".into(), value);
        }
        if let Some(value) = self.exit {
            body.insert("observed_exit".into(), value);
        }
        if let Some(value) = self.committed {
            body.insert("committed_sequence".into(), Value::String(value));
        }
        Value::Object(body)
    }
}
