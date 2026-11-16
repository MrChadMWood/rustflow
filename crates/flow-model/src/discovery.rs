//! Immutable producer-bound keyed discovery; NOT an expansion launch contract.
use crate::{Error, Limits, asset, identity, value, worker};
use serde_json::{Value, json};

pub struct KeyedDiscovery {
    record: Value,
}

impl KeyedDiscovery {
    pub fn new(
        producer: &Value,
        inputs: &[String],
        cardinality: u64,
        digests: [&str; 3],
        limits: Limits,
    ) -> Result<Self, Error> {
        // Validate before cloning the producer or sorting caller declarations.
        validate_producer(producer, limits)?;
        let mut names = identity::normalized_identifiers(inputs, limits)?;
        if names != inputs {
            return Err(Error("INVALID_DISCOVERY_INPUTS"));
        }
        names.sort();
        let payload = json!({"format_version":1,"producer":producer,"input_names":names,
            "key_codec":"nfc-text:1","cardinality":cardinality.to_string(),
            "key_set_digest":digests[0],"order_digest":digests[1],"rows_digest":digests[2]});
        let record = json!({"schema_version":1,"record_type":"discovery",
            "record_id":identity::content_id("discovery", &payload, limits)?,"payload":payload});
        Self::parse(&record, limits)
    }

    pub fn parse(record: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(record, limits)?;
        value::exact_fields(
            record.as_object().ok_or(Error("INVALID_DISCOVERY"))?,
            &["schema_version", "record_type", "record_id", "payload"],
        )?;
        if record["schema_version"] != 1 || record["record_type"] != "discovery" {
            return Err(Error("INVALID_DISCOVERY"));
        }
        let payload = &record["payload"];
        value::exact_fields(
            payload.as_object().ok_or(Error("INVALID_DISCOVERY"))?,
            &[
                "format_version",
                "producer",
                "input_names",
                "key_codec",
                "cardinality",
                "key_set_digest",
                "order_digest",
                "rows_digest",
            ],
        )?;
        if payload["format_version"] != 1 || payload["key_codec"] != "nfc-text:1" {
            return Err(Error("INVALID_DISCOVERY"));
        }
        validate_producer(&payload["producer"], limits)?;
        unsigned(&payload["cardinality"], false)?;
        let inputs = payload["input_names"]
            .as_array()
            .ok_or(Error("INVALID_DISCOVERY_INPUTS"))?;
        let mut last: Option<&str> = None;
        for input in inputs {
            let name = input.as_str().ok_or(Error("INVALID_DISCOVERY_INPUTS"))?;
            asset::identifier(name, limits)?;
            if last.is_some_and(|previous| previous >= name) {
                return Err(Error("INVALID_DISCOVERY_INPUTS"));
            }
            last = Some(name);
        }
        for name in ["key_set_digest", "order_digest", "rows_digest"] {
            digest(&payload[name])?;
        }
        if record["record_id"] != identity::content_id("discovery", payload, limits)? {
            return Err(Error("IDENTITY_MISMATCH"));
        }
        Ok(Self {
            record: record.clone(),
        })
    }

    pub fn record(&self) -> &Value {
        &self.record
    }
}

fn unsigned(value: &Value, positive: bool) -> Result<u64, Error> {
    let count = worker::unsigned(value.as_str().ok_or(Error("INVALID_DISCOVERY"))?)?;
    if positive && count == 0 {
        return Err(Error("INVALID_DISCOVERY"));
    }
    Ok(count)
}
fn digest(value: &Value) -> Result<(), Error> {
    let text = value.as_str().ok_or(Error("INVALID_DISCOVERY"))?;
    asset::content_ref(&format!("blob:{text}"), "blob")
}
fn validate_producer(producer: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(producer, limits)?;
    value::exact_fields(
        producer.as_object().ok_or(Error("INVALID_DISCOVERY"))?,
        &[
            "transport",
            "command_id",
            "output_name",
            "result_id",
            "blob_digest",
            "byte_count",
            "completion_sequence",
            "incarnation",
            "owner_generation",
            "profile_id",
        ],
    )?;
    if producer["transport"] != "rustflow-keyed-rows-jsonl:1" {
        return Err(Error("INVALID_DISCOVERY"));
    }
    for domain in ["command", "incarnation"] {
        let field = if domain == "command" {
            "command_id"
        } else {
            "incarnation"
        };
        if !producer[field]
            .as_str()
            .is_some_and(|s| identity::is_event_id(domain, s))
        {
            return Err(Error("INVALID_DISCOVERY"));
        }
    }
    for (field, domain) in [("result_id", "result"), ("profile_id", "profile")] {
        asset::content_ref(
            producer[field].as_str().ok_or(Error("INVALID_DISCOVERY"))?,
            domain,
        )?;
    }
    asset::identifier(
        producer["output_name"]
            .as_str()
            .ok_or(Error("INVALID_DISCOVERY"))?,
        limits,
    )?;
    digest(&producer["blob_digest"])?;
    unsigned(&producer["byte_count"], false)?;
    unsigned(&producer["completion_sequence"], true)?;
    unsigned(&producer["owner_generation"], true)?;
    Ok(())
}
