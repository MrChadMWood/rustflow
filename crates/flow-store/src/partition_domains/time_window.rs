//! Read-only local-civil windows over exact registered sparse TIME bindings.
use super::*;
use flow_model::partition::window::{LocalGrain, TimeWindowQuery};

pub(in crate::workspace) fn require_months(
    c: &Connection,
    p: &OperationalProfile,
) -> Result<(), Error> {
    if !expansion_families::capability(c, p, crate::storage_format::MONTHLY_CALENDAR_WINDOWS)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Fence both construction installation and retained construction readers. A
/// definition with new grammar must not enter a legacy workspace's history.
pub(in crate::workspace) fn check_definition(
    c: &Connection,
    p: &OperationalProfile,
    payload: &Value,
) -> Result<(), Error> {
    for task in payload["tasks"]
        .as_array()
        .ok_or(Error("INVALID_DEFINITION"))?
    {
        read_operation::step(c, 1)?;
        if let Some(windows) = task.get("input_windows").and_then(Value::as_object) {
            for window in windows.values() {
                read_operation::step(c, 1)?;
                if window["window"]["grain"] == "MONTH" {
                    require_months(c, p)?;
                }
            }
        }
    }
    Ok(())
}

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

    fn monthly_pin(
        &self,
        query: &TimeWindowQuery<'_>,
        p: &OperationalProfile,
        c: &Connection,
    ) -> Result<Value, Error> {
        let intervals = &self.intervals;
        let members = self.subset.member_indices();
        let nodes = intervals
            .len()
            .checked_mul(4)
            .and_then(|n| n.checked_add(members.len()))
            .and_then(|n| n.checked_add(24))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if nodes > p.limits.nodes || p.limits.depth < 4 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // Cover all scalar copies, canonical/projection construction and vector
        // growth before allocating. Larger aggregate pin maps are admitted by
        // write_canonical/the enclosing read-operation budget as well.
        let work = query
            .axis_binding_id
            .len()
            .checked_add(self.space.id().len())
            .and_then(|n| n.checked_add(self.axis().len()))
            .and_then(|n| n.checked_add(self.calendar.contract_id().len()))
            .and_then(|n| n.checked_add(self.calendar.source_digest().len()))
            .and_then(|n| n.checked_mul(12))
            .and_then(|n| {
                intervals
                    .len()
                    .checked_mul(512)
                    .and_then(|m| n.checked_add(m))
            })
            .and_then(|n| members.len().checked_mul(64).and_then(|m| n.checked_add(m)))
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::step(c, work)?;
        // Conservative owned component envelope for the projection, canonical
        // scratch and receipt copies. This is debt in the existing shared pool,
        // not a renewed allowance per query or a new resource framework.
        read_operation::native_owned_memory(
            c,
            work.checked_mul(16).ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let projected: Vec<_> = intervals
            .iter()
            .map(|interval| {
                object!({
            "start_utc":interval.start_utc.to_string(),"end_utc":interval.end_utc.to_string(),
            "offset_seconds":interval.offset_seconds.to_string()})
            })
            .collect();
        Ok(
            object!({"format_version":1,"axis_binding_id":query.axis_binding_id,
            "space_revision_id":self.space.id(),"axis":self.axis(),"grain":"MONTH",
            "calendar_contract_id":self.calendar.contract_id(),"source_digest":self.calendar.source_digest(),
            "anchor_local_seconds":query.anchor_local_seconds.to_string(),"preceding_grains":query.preceding_grains.to_string(),
            "window_start_local":query.window.start().to_string(),"window_end_local":query.window.end().to_string(),
            "utc_intervals":projected,"subset":self.subset}),
        )
    }
}

/// Retain native resolved boundaries with the ordinary immutable workflow birth.
/// The same derivation authenticates them on every owning native history read.
pub(in crate::workspace) fn monthly_pins(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    definition: &Value,
) -> Result<Option<Value>, Error> {
    let mut pins = serde_json::Map::new();
    let mut admitted_bytes = 2usize;
    let mut admitted_nodes = 1usize;
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        read_operation::step(c, 1)?;
        let Some(groups) = task.get("input_windows").and_then(Value::as_object) else {
            continue;
        };
        let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        for (label, group) in groups {
            read_operation::step(c, 1)?;
            if group["window"]["grain"] != "MONTH" {
                continue;
            }
            // Caller validated the complete task grammar. Re-admit the selected
            // query and every native root at its original invocation cut.
            let query = TimeWindowQuery::parse(&group["window"], p.limits, &mut |n| {
                read_operation::step(c, n)
            })?;
            let resolved = resolve_window(c, p, owner, cut, &query, true)?;
            read_operation::step(
                c,
                path.len()
                    .checked_add(label.len())
                    .and_then(|n| n.checked_mul(6))
                    .and_then(|n| n.checked_add(256))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let pin = resolved.monthly_pin(&query, p, c)?;
            let encoded = canonical(&pin, p)?;
            admitted_bytes = admitted_bytes
                .checked_add(encoded.len())
                .and_then(|n| {
                    path.len()
                        .checked_add(label.len())
                        .and_then(|keys| keys.checked_mul(6))
                        .and_then(|keys| n.checked_add(keys))
                })
                .and_then(|n| n.checked_add(16))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            admitted_nodes = resolved
                .intervals
                .len()
                .checked_mul(4)
                .and_then(|n| n.checked_add(resolved.subset.member_indices().len()))
                .and_then(|n| n.checked_add(24))
                .and_then(|n| admitted_nodes.checked_add(n))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if admitted_bytes > p.limits.bytes || admitted_nodes > p.limits.nodes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let task_pins = pins.entry(path.to_owned()).or_insert_with(|| object!({}));
            task_pins
                .as_object_mut()
                .ok_or(Error("CORRUPT_STORE"))?
                .insert(label.clone(), pin);
        }
    }
    if pins.is_empty() {
        return Ok(None);
    }
    let value = Value::Object(pins);
    // Whole-map limits are additional to the component pre-growth admissions.
    canonical(&value, p)?;
    Ok(Some(value))
}

/// Reuse the same bounded derivation as the writer, then compare the complete
/// format1 wire meaning. The retained slice grants no native authority: all
/// registry/calendar/membership/cut proofs complete before pin comparison.
pub(in crate::workspace) fn verify_monthly_pins(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    definition: &Value,
    retained: Option<json::CanonicalSlice<'_>>,
) -> Result<(), Error> {
    let expected = monthly_pins(c, p, owner, cut, definition)?;
    match (retained, expected) {
        (None, None) => Ok(()),
        (Some(actual), Some(expected)) if actual.read().equals_value(&expected)? => Ok(()),
        _ => Err(Error("CORRUPT_STORE")),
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
    if query.grain == LocalGrain::Month {
        require_months(c, p)?;
    }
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
    let intervals = if query.grain == LocalGrain::Month {
        calendar.resolve_local_window_unique_boundaries(query.window, p.limits, &mut charge)?
    } else {
        calendar.resolve_local_window(query.window, p.limits, &mut charge)?
    };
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
    /// Passive authenticated monthly boundary facts, without task/validator code.
    pub fn monthly_calendar_windows(&self, input: &Value) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            flow_model::value::exact_fields(
                input
                    .as_object()
                    .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))?,
                &["workflow_id"],
            )?;
            let id = input["workflow_id"]
                .as_str()
                .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))?;
            let initial = self.monthly_workflow(id)?;
            let pins = initial
                .get("monthly_windows")
                .expect("validated monthly workflow");
            read_operation::copy_value(&self.connection, self.profile, pins, 0)?;
            let reply = object!({"workflow_id":id,"monthly_windows":pins,"authority":"RETAINED_NATIVE_MONTHLY_WINDOWS",
                "execution_authorized":false});
            read_operation::response(self.profile, &reply)?;
            Ok(reply)
        })();
        operation.finish(&self.connection, result)
    }

    fn monthly_workflow(&self, id: &str) -> Result<workflows::WorkflowInitialView, Error> {
        valid_intent(id)?;
        read_operation::bind_root(&self.connection, self.profile, &self._root)?;
        let initial = workflows::initial(&self.connection, self.profile, id)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        if initial["committed_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .is_none_or(|seq| seq > self.cut)
        {
            return Err(Error("CONTEXT_NOT_AT_CUT"));
        }
        if initial.get("monthly_windows").is_none() {
            return Err(Error("MONTHLY_WINDOWS_NOT_FOUND"));
        }
        let owner = OwnerStamp {
            incarnation: initial["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: initial["owner_generation"]
                .as_str()
                .and_then(|n| n.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let source = context_records::read(
            &self.connection,
            self.profile,
            &owner,
            self.cut,
            initial["construction"]["bindings"]["source_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        let source_bytes = source["payload"]["byte_count"]
            .as_str()
            .and_then(|n| n.parse::<usize>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            &self.connection,
            source_bytes
                .checked_mul(4)
                .and_then(|n| n.checked_add(512))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        source_capture::read_bytes(
            &self._root,
            source.into_owned(&self.connection)?,
            self.profile,
            source_capture_budget(self.profile)?,
        )?;
        Ok(initial)
    }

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
                "grain":query.grain.as_str(),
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
