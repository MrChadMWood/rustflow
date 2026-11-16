//! Exact registered metadata targets, never physical availability or reuse proof.
use super::*;
use serde::Deserialize;

pub(super) fn check(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    pins: &[Value],
) -> Result<(), Error> {
    if pins.len() > p.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut ids = Vec::new();
    for pin in pins {
        let id = pin["target_binding_id"]
            .as_str()
            .ok_or(Error("INVALID_ASSET_DECLARATION"))?;
        flow_model::asset::content_ref(id, "asset_binding")?;
        read_operation::step(c, id.len() + 128)?;
        let sequence: Option<i64> = c
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        let sequence = match sequence {
            Some(sequence) => sequence,
            None => {
                let request = context_request_digest("register_asset_record", id, p)?;
                let evidence:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='ASSET_RECORD_REGISTERED') OR EXISTS(SELECT 1 FROM read_projection_versions WHERE entity_key=?1) OR EXISTS(SELECT 1 FROM intents WHERE operation='register_asset_record' AND request_digest=?2)",params![id,request],|row|row.get(0)).map_err(db_error)?;
                return Err(Error(if evidence {
                    "CORRUPT_STORE"
                } else {
                    "REGISTERED_ASSET_BINDING_NOT_FOUND"
                }));
            }
        };
        if sequence > cut {
            return Err(Error("CONTEXT_NOT_AT_CUT"));
        }
        let record = assets::registered_view(c, p, owner, cut, id)?;
        if record["record_type"] != "asset_binding" {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::copy_value(c, p, &pin["target_key"], 0)?;
        let expected = identity::content_id("asset_key", &pin["target_key"], p.limits)?;
        if record["payload"]["asset_key_id"] != expected
            || record["payload"]["scope"] != pin["scope"]
            || !record["payload"]["partition"].is_null()
        {
            return Err(Error("REGISTERED_ASSET_TARGET_MISMATCH"));
        }
        ids.push(id.to_owned());
    }
    assets::validate_binding_closures(c, p, owner, cut, &ids).map_err(|error| {
        if error == Error("ASSET_RECORD_NOT_FOUND") {
            Error("CORRUPT_STORE")
        } else {
            error
        }
    })
}

pub(super) fn definition(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    payload: &Value,
) -> Result<(), Error> {
    if let Some(pins) = payload
        .get("asset_graph")
        .and_then(|graph| graph.get("registered"))
    {
        let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
        let result = (|| {
            check(
                c,
                p,
                &stamp(c)?,
                cut,
                pins.as_array().ok_or(Error("CORRUPT_STORE"))?,
            )
        })();
        operation.finish(c, result)?;
    }
    Ok(())
}

impl Store<'_> {
    /// Whole public array admission, followed by one aggregate owner/cut/closure check.
    pub fn validate_registered_asset_targets(&self, targets: &Value) -> Result<(), Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            read_operation::copy_value(&self.connection, self.profile, targets, 0)?;
            identity::canonical(targets, self.profile.limits)?;
            let pins = targets
                .as_array()
                .ok_or(Error("INVALID_ASSET_DECLARATION"))?;
            if pins.len() > self.profile.query_rows {
                return Err(Error("RESOURCE_LIMIT"));
            }
            for pin in pins {
                let value = flow_model::asset_graph::RegisteredDeclaration::deserialize(pin)
                    .map_err(|_| Error("INVALID_ASSET_DECLARATION"))?;
                flow_model::asset_graph::key_id(&value.key, self.profile.limits)?;
                flow_model::asset_graph::key_id(&value.target_key, self.profile.limits)?;
                value.scope.validate(self.profile.limits)?;
                flow_model::asset::content_ref(&value.target_binding_id, "asset_binding")?;
            }
            check(
                &self.connection,
                self.profile,
                &self.stamp,
                publication::cut(&self.connection)?,
                pins,
            )?;
            self.artifact_owner()
        })();
        operation.finish(&self.connection, result)
    }
}

#[cfg(test)]
#[path = "asset_pins_tests.rs"]
mod tests;
