//! Observed worker runtimes and authored task runtime requirements.
//!
//! An observation is measured by the trusted local launcher from the exact
//! interpreter a worker incarnation launches task code with, and is bound once
//! to that incarnation at registration. A requirement is part of a task's
//! immutable placement binding. Neither is a declaration in the policy
//! snapshot, a path, a host identity or remote attestation.

use flow_model::native_task::Rejection;
use serde::{Deserialize, Serialize};

/// Bound on the canonical retained observation bytes (both backends check it).
pub const MAX_RUNTIME_BYTES: usize = 1024;
const MAX_TOKEN_BYTES: usize = 128;

/// Interpreter and SDK identity reported by the selected worker interpreter.
/// `python` is `platform.python_version()`; `sdk` is the installed RustFlow
/// distribution version (it includes the source revision for preview builds).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeObservation {
    pub implementation: String,
    pub python: String,
    pub system: String,
    pub machine: String,
    pub sdk: String,
}

/// Hard runtime pins required by one task. Every present field must match the
/// worker's retained observation. `python` is `MAJOR.MINOR` or an exact
/// `MAJOR.MINOR.PATCH`; `implementation` and `sdk` compare exactly.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeRequirement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implementation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdk: Option<String>,
}

/// Why a worker's retained runtime does not satisfy a task's requirement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeMismatch {
    /// The requirement exists but this incarnation retains no observation.
    Unobserved,
    Implementation {
        required: String,
        observed: String,
    },
    Interpreter {
        required: String,
        observed: String,
    },
    Sdk {
        required: String,
        observed: String,
    },
}

fn token(value: &str) -> bool {
    value.len() <= MAX_TOKEN_BYTES
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
        && !value.contains("..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'+'))
}

fn python_requirement(value: &str) -> bool {
    let parts = value.split('.').collect::<Vec<_>>();
    (2..=3).contains(&parts.len())
        && parts.iter().all(|part| {
            !part.is_empty() && part.len() <= 4 && part.bytes().all(|b| b.is_ascii_digit())
        })
}

impl RuntimeObservation {
    pub fn valid(&self) -> bool {
        [
            &self.implementation,
            &self.python,
            &self.system,
            &self.machine,
            &self.sdk,
        ]
        .into_iter()
        .all(|value| token(value))
            && self
                .python
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_digit)
    }

    /// Canonical bounded bytes retained with the worker registration.
    pub fn encode(&self) -> Result<String, Rejection> {
        if !self.valid() {
            return Err(Rejection::Invalid);
        }
        let encoded = serde_json::to_string(self).map_err(|_| Rejection::Invalid)?;
        if encoded.len() > MAX_RUNTIME_BYTES {
            return Err(Rejection::Invalid);
        }
        Ok(encoded)
    }

    /// Decode retained bytes, refusing anything but the canonical encoding.
    pub fn decode_retained(encoded: &str) -> Result<Self, Rejection> {
        if encoded.len() > MAX_RUNTIME_BYTES {
            return Err(Rejection::Invalid);
        }
        let observed: Self = serde_json::from_str(encoded).map_err(|_| Rejection::Invalid)?;
        if observed.encode()? != encoded {
            return Err(Rejection::Invalid);
        }
        Ok(observed)
    }

    fn python_matches(&self, required: &str) -> bool {
        self.python == required
            || self
                .python
                .strip_prefix(required)
                .is_some_and(|rest| rest.starts_with('.'))
    }
}

impl RuntimeRequirement {
    /// At least one pin, each well formed.
    pub fn valid(&self) -> bool {
        (self.implementation.is_some() || self.python.is_some() || self.sdk.is_some())
            && self.implementation.as_deref().is_none_or(token)
            && self.sdk.as_deref().is_none_or(token)
            && self.python.as_deref().is_none_or(python_requirement)
    }

    /// Every unmet pin, in a stable order. An absent observation is one reason.
    pub fn reasons(&self, observed: Option<&RuntimeObservation>) -> Vec<RuntimeMismatch> {
        let Some(observed) = observed else {
            return vec![RuntimeMismatch::Unobserved];
        };
        let mut reasons = Vec::new();
        if let Some(required) = &self.implementation
            && required != &observed.implementation
        {
            reasons.push(RuntimeMismatch::Implementation {
                required: required.clone(),
                observed: observed.implementation.clone(),
            });
        }
        if let Some(required) = &self.python
            && !observed.python_matches(required)
        {
            reasons.push(RuntimeMismatch::Interpreter {
                required: required.clone(),
                observed: observed.python.clone(),
            });
        }
        if let Some(required) = &self.sdk
            && required != &observed.sdk
        {
            reasons.push(RuntimeMismatch::Sdk {
                required: required.clone(),
                observed: observed.sdk.clone(),
            });
        }
        reasons
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observed(python: &str) -> RuntimeObservation {
        RuntimeObservation {
            implementation: "CPython".into(),
            python: python.into(),
            system: "Linux".into(),
            machine: "x86_64".into(),
            sdk: "0.1.0.dev0+gabc".into(),
        }
    }

    #[test]
    fn python_pins_match_minor_or_exact_release_only() {
        let require = |python: &str| RuntimeRequirement {
            python: Some(python.into()),
            ..RuntimeRequirement::default()
        };
        assert!(
            require("3.14")
                .reasons(Some(&observed("3.14.7")))
                .is_empty()
        );
        assert!(
            require("3.14.7")
                .reasons(Some(&observed("3.14.7")))
                .is_empty()
        );
        assert!(
            require("3.15")
                .reasons(Some(&observed("3.15.0a1")))
                .is_empty()
        );
        for (required, python) in [("3.1", "3.14.7"), ("3.14", "3.13.15"), ("3.14.6", "3.14.7")] {
            assert_eq!(
                require(required).reasons(Some(&observed(python))),
                [RuntimeMismatch::Interpreter {
                    required: required.into(),
                    observed: python.into()
                }]
            );
        }
        assert_eq!(require("3.14").reasons(None), [RuntimeMismatch::Unobserved]);
        for invalid in ["3", "3.14.7.1", "3.x", "", "3..14", "3.14+"] {
            assert!(!require(invalid).valid(), "{invalid}");
        }
        assert!(!RuntimeRequirement::default().valid());
    }

    #[test]
    fn every_unmet_pin_is_explained_and_retained_bytes_are_canonical() {
        let required = RuntimeRequirement {
            implementation: Some("PyPy".into()),
            python: Some("3.14".into()),
            sdk: Some("0.2.0".into()),
        };
        assert_eq!(
            required.reasons(Some(&observed("3.13.15"))),
            [
                RuntimeMismatch::Implementation {
                    required: "PyPy".into(),
                    observed: "CPython".into()
                },
                RuntimeMismatch::Interpreter {
                    required: "3.14".into(),
                    observed: "3.13.15".into()
                },
                RuntimeMismatch::Sdk {
                    required: "0.2.0".into(),
                    observed: "0.1.0.dev0+gabc".into()
                },
            ]
        );
        let encoded = observed("3.14.7").encode().unwrap();
        assert_eq!(
            RuntimeObservation::decode_retained(&encoded).unwrap(),
            observed("3.14.7")
        );
        let spaced = encoded.replace(',', ", ");
        assert!(RuntimeObservation::decode_retained(&spaced).is_err());
        assert!(RuntimeObservation::decode_retained(&encoded.replace("Linux", "/usr")).is_err());
        let extra = encoded.replace('}', r#","path":"x"}"#);
        assert!(RuntimeObservation::decode_retained(&extra).is_err());
    }
}
