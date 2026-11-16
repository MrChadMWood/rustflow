//! Read-only local-civil windows over exact registered sparse TIME bindings.
use super::*;
use flow_model::partition::window::{LocalGrain, TimeWindowQuery};

/// Authenticated sparse window derivation at an explicit caller-owned cut. This
/// has no response envelope and grants no producer execution or DATA permission.
pub(super) struct ResolvedWindow {
    record: read_operation::ReadValue,
    space: Arc<PinnedSpace>,
    calendar: Arc<flow_model::calendar::PinnedCalendar>,
    intervals: Vec<flow_model::calendar::OffsetInterval>,
    pub(super) subset: flow_model::partition::PartitionSubset,
}

impl ResolvedWindow {
    fn axis(&self) -> &str {
        self.record["payload"]["axis"]
            .as_str()
            .expect("validated registered TIME binding")
    }
}

/// Requires a validated query and an active outer read operation. Never start a
/// clock or reset an inherited budget per window/group.
pub(super) fn resolve_window(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    query: &TimeWindowQuery<'_>,
    declared: bool,
) -> Result<ResolvedWindow, Error> {
    let mut charge = |n| read_operation::step(c, n);
    let record = assets::registered_view(c, p, owner, cut, query.axis_binding_id)
        .map_err(|error| declared_root_error(c, p, query.axis_binding_id, declared, error))?;
    let space_id = record["payload"]["space_revision_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let space =
        pinned_space(c, p, owner, cut, space_id).map_err(time_axis::retained_binding_error)?;
    // The exact-context TIME proof independently authenticates this root and full
    // membership. Only its immutable compiled derivation is shared; neither a
    // cached calendar nor metadata can establish a new owner/cut's authority.
    let pin = invocation_time_pin_view(c, p, owner, cut, query.axis_binding_id, &space, declared)
        .map_err(time_axis::retained_binding_error)?;
    let calendar = pin.calendar()?;
    let axis = record["payload"]["axis"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let intervals = calendar.resolve_local_window(query.window, p.limits, &mut charge)?;
    let subset =
        flow_core::partition::window::select(&space, axis, &intervals, p.limits, &mut charge)?;
    Ok(ResolvedWindow {
        record,
        space,
        calendar,
        intervals,
        subset,
    })
}

impl Snapshot<'_> {
    pub fn partition_time_window(&self, input: &Value) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let mut charge = |n| read_operation::step(&self.connection, n);
            let query = TimeWindowQuery::parse(input, self.profile.limits, &mut charge)?;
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
            let resolved = resolve_window(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &query,
                false,
            )?;
            let axis = resolved.axis();
            let record = &resolved.record;
            let space = &resolved.space;
            let calendar = &resolved.calendar;
            let intervals = &resolved.intervals;
            let subset = &resolved.subset;
            // Whole reply structure, not just the independently admitted
            // intervals and subset, must fit before constructing its JSON tree.
            let nodes = intervals
                .len()
                .checked_mul(4)
                .and_then(|n| n.checked_add(subset.member_indices().len()))
                .and_then(|n| n.checked_add(24))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let depth = if intervals.is_empty() && subset.member_indices().is_empty() {
                2
            } else {
                3
            };
            if nodes > self.profile.limits.nodes || depth > self.profile.limits.depth {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let text_bytes = [
                query.axis_binding_id,
                space.id(),
                axis,
                calendar.contract_id(),
                calendar.source_digest(),
            ]
            .iter()
            .try_fold(0usize, |sum, text| {
                sum.checked_add(text.len()).ok_or(Error("RESOURCE_LIMIT"))
            })?;
            // Admit projection construction and copied strings/indices before
            // allocating JSON objects. Serialization/response bounds stay separate.
            charge(
                text_bytes
                    .checked_mul(6)
                    .and_then(|n| {
                        intervals
                            .len()
                            .checked_mul(256)
                            .and_then(|s| n.checked_add(s))
                    })
                    .and_then(|n| {
                        subset
                            .member_indices()
                            .len()
                            .checked_mul(32)
                            .and_then(|s| n.checked_add(s))
                    })
                    .and_then(|n| n.checked_add(2048))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let calendar_selection = if intervals.is_empty() {
                "NO_UTC_CANDIDATES"
            } else {
                "HAS_UTC_INTERVALS"
            };
            let mut projected = Vec::with_capacity(intervals.len());
            for interval in &resolved.intervals {
                projected.push(object!({"start_utc":interval.start_utc.to_string(),
                    "end_utc":interval.end_utc.to_string(),"offset_seconds":interval.offset_seconds.to_string()}));
            }
            let mut data = object!({"axis_binding_id":query.axis_binding_id,"space_revision_id":space.id(),
                "axis":axis,"calendar_contract_id":calendar.contract_id(),"source_digest":calendar.source_digest(),
                "start_utc":record["payload"]["start_utc"],"end_utc":record["payload"]["end_utc"],
                "grain":match query.grain { LocalGrain::Hour => "HOUR", LocalGrain::Day => "DAY" },
                "anchor_local_seconds":query.anchor_local_seconds.to_string(),"preceding_grains":query.preceding_grains.to_string(),
                "window_start_local":query.window.start().to_string(),"window_end_local":query.window.end().to_string(),
                "calendar_selection":calendar_selection,"utc_intervals":null,"subset":subset,
                "read_cut":self.cut.to_string(),"authority":"REGISTERED_TIME_WINDOW_PREVIEW",
                "workflow_consumption":"NOT_INFERRED","completeness":"NOT_EVALUATED",
                "native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
            data["utc_intervals"] = Value::Array(projected);
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
