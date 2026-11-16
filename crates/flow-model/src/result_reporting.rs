//! Explicit operator trust in ordinary Python results, separate from code trust.
use crate::Error;
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResultReporting {
    #[default]
    Restrictive,
    TrustedPythonV1,
}

impl ResultReporting {
    pub fn parse(value: Option<&Value>) -> Result<Self, Error> {
        match value {
            None => Ok(Self::Restrictive),
            Some(Value::String(name)) if name == "RESTRICTIVE_V1" => Ok(Self::Restrictive),
            Some(Value::String(name)) if name == "TRUSTED_PYTHON_V1" => Ok(Self::TrustedPythonV1),
            _ => Err(Error("UNSUPPORTED_RESULT_REPORTING")),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Restrictive => "RESTRICTIVE_V1",
            Self::TrustedPythonV1 => "TRUSTED_PYTHON_V1",
        }
    }
}
