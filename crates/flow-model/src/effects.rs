//! Explicit nonsecret external operation declarations. These values grant no permission.
use crate::{Error, Limits, identity, value::exact_fields};
use serde_json::{Value, json};

#[derive(Clone, Debug)]
pub struct EffectRequest {
    raw: Value,
    key: String,
}

impl EffectRequest {
    pub fn parse(raw: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(raw, limits)?;
        exact_fields(
            raw.as_object().ok_or(Error("INVALID_EFFECT_REQUEST"))?,
            &[
                "version",
                "account_scope",
                "destination",
                "operation_key",
                "arguments",
                "contract",
                "dedup_expires_unix_ms",
                "previous_operation",
                "observation_output",
            ],
        )?;
        if raw["version"] != 1 {
            return Err(Error("INVALID_EFFECT_REQUEST"));
        }
        for field in [
            "account_scope",
            "destination",
            "operation_key",
            "contract",
            "observation_output",
        ] {
            if raw[field]
                .as_str()
                .is_none_or(|s| s.is_empty() || s.chars().any(char::is_control))
            {
                return Err(Error("INVALID_EFFECT_REQUEST"));
            }
        }
        if !raw["arguments"].is_object() {
            return Err(Error("INVALID_EFFECT_REQUEST"));
        }
        for argument in raw["arguments"]
            .as_object()
            .ok_or(Error("INVALID_EFFECT_REQUEST"))?
            .values()
        {
            crate::value::validate(argument, limits)?;
        }
        if !raw["dedup_expires_unix_ms"].is_null() {
            crate::worker::unsigned(
                raw["dedup_expires_unix_ms"]
                    .as_str()
                    .ok_or(Error("INVALID_EFFECT_REQUEST"))?,
            )?;
        }
        if !raw["previous_operation"].is_null() {
            crate::asset::content_ref(
                raw["previous_operation"]
                    .as_str()
                    .ok_or(Error("INVALID_EFFECT_REQUEST"))?,
                "effect_intent",
            )?;
        }
        let key = identity::content_id(
            "effect_intent",
            &json!({"account_scope":raw["account_scope"],"operation_key":raw["operation_key"]}),
            limits,
        )?;
        if raw["previous_operation"] == key {
            return Err(Error("EFFECT_INTENT_COLLISION"));
        }
        Ok(Self {
            raw: raw.clone(),
            key,
        })
    }

    pub fn declaration(&self) -> &Value {
        &self.raw
    }
    pub fn operation_id(&self) -> &str {
        &self.key
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectCertainty {
    Applied,
    NotApplied,
    Unknown,
}

impl EffectCertainty {
    pub fn name(self) -> &'static str {
        match self {
            Self::Applied => "CONFIRMED_APPLIED",
            Self::NotApplied => "CONFIRMED_NOT_APPLIED",
            Self::Unknown => "UNKNOWN",
        }
    }

    pub fn parse(name: &str) -> Result<Self, Error> {
        match name {
            "CONFIRMED_APPLIED" => Ok(Self::Applied),
            "CONFIRMED_NOT_APPLIED" => Ok(Self::NotApplied),
            "UNKNOWN" => Ok(Self::Unknown),
            _ => Err(Error("INVALID_EFFECT_OBSERVATION")),
        }
    }
}
