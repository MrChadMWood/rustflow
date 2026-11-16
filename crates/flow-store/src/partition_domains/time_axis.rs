//! Native finite calendar/axis bindings, independent of ordinary invocation meaning.
use super::*;
use flow_model::{
    calendar::PinnedCalendar,
    partition::time::{TimeAxisFields, TimeAxisQuery, utc_value},
};

pub(super) fn retained_binding_error(error: Error) -> Error {
    // A registered binding was accepted against this exact membership. Its
    // impossible semantic closure is corruption; operational errors stay distinct.
    if error.0.starts_with("INVALID_")
        || error.0.starts_with("UNSUPPORTED_")
        || matches!(
            error.0,
            "ASSET_RECORD_NOT_FOUND"
                | "ASSET_RECORD_KIND_MISMATCH"
                | "TIME_AXIS_NOT_IN_SPACE"
                | "TIME_AXIS_OUTSIDE_HORIZON"
                | "PARTITION_SPACE_REVISION_MISMATCH"
                | "CONTEXT_NOT_AT_CUT"
                | "CALENDAR_HORIZON_UNPROVEN"
                | "CALENDAR_LOCAL_TIME_UNSPECIFIED"
                | "TZIF_FOOTER_BOUNDARY_MISMATCH"
        )
    {
        Error("CORRUPT_STORE")
    } else {
        error
    }
}

pub(crate) fn compile(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    fields: &TimeAxisFields<'_>,
) -> Result<(Arc<PinnedSpace>, PinnedCalendar), Error> {
    let space = pinned_space(c, p, owner, cut, fields.space_revision_id())?;
    let calendar =
        fields.compile_with_future_rules(&space, p.limits, &mut |n| read_operation::step(c, n))?;
    Ok((space, calendar))
}

impl Snapshot<'_> {
    /// Resolve local clock seconds against an explicitly selected registered
    /// TIME_INSTANTS binding. Never infer a binding for an ordinary invocation.
    pub fn resolve_time_axis(&self, input: &Value) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let mut charge = |n| read_operation::step(&self.connection, n);
            let query = TimeAxisQuery::parse(input, self.profile.limits, &mut charge)?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            // Borrow the proven wire view. No discarded owned hex/tree copy.
            let record = assets::registered_view(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                query.axis_binding_id,
            )?;
            let fields =
                TimeAxisFields::parse(&record["payload"], self.profile.limits, &mut charge)
                    .map_err(retained_binding_error)?;
            let (space, calendar) =
                compile(&self.connection, self.profile, &owner, self.cut, &fields)
                    .map_err(retained_binding_error)?;
            let candidates = calendar.resolve_local(query.local_seconds, &mut charge)?;
            let resolution = match candidates.len() {
                0 => "GAP",
                1 => "UNIQUE",
                _ => "AMBIGUOUS",
            };
            charge(
                candidates
                    .len()
                    .checked_mul(128)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let mut resolved = Vec::with_capacity(candidates.len());
            for utc in candidates {
                charge(20)?;
                let mut members = Vec::new();
                for (index, member) in space.space().members.iter().enumerate() {
                    charge(fields.axis().len() + 1)?;
                    if utc_value(
                        member.get(fields.axis()).ok_or(Error("CORRUPT_STORE"))?,
                        &mut charge,
                    )? == utc
                    {
                        charge(
                            40 + if members.len() == members.capacity() {
                                members.len()
                            } else {
                                0
                            },
                        )?;
                        members.push(index);
                    }
                }
                resolved.push(
                    object!({"utc_seconds":utc.to_string(), "matching_member_indices":members}),
                );
            }
            charge(
                query.axis_binding_id.len()
                    + space.id().len()
                    + fields.axis().len()
                    + calendar.contract_id().len()
                    + calendar.source_digest().len()
                    + 512,
            )?;
            let mut data = object!({"axis_binding_id":query.axis_binding_id, "space_revision_id":space.id(),
                "axis":fields.axis(), "kind":"TIME_INSTANTS", "calendar_contract_id":calendar.contract_id(),
                "source_digest":calendar.source_digest(), "start_utc":record["payload"]["start_utc"],
                "end_utc":record["payload"]["end_utc"], "local_seconds":query.local_seconds.to_string(),
                "resolution":resolution, "candidates":null, "read_cut":self.cut.to_string(),
                "authority":"REGISTERED_TIME_AXIS_BINDING", "workflow_consumption":"NOT_INFERRED",
                "native_checks":"NOT_RUN", "publication":"NOT_PUBLISHED"});
            data["candidates"] = Value::Array(resolved);
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
