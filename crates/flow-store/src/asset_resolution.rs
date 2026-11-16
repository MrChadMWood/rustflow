//! Exact registered virtual-alias meaning at one cut. No expression execution,
//! materialization lookup, physical read, acceptance or scheduling authority.
use super::*;
use flow_model::asset;
use std::collections::BTreeSet;

impl Snapshot<'_> {
    pub fn resolve_asset_binding(&self, id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.resolve_asset_binding_inner(id).and_then(|value| {
            read_operation::response(self.profile, &value)?;
            Ok(value)
        });
        operation.finish(&self.connection, result)
    }

    fn resolve_asset_binding_inner(&self, id: &str) -> Result<Value, Error> {
        self.asset_reader_live()?;
        asset::content_ref(id, "asset_binding")?;
        let header = self.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: header["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            generation: header["generation"]
                .as_str()
                .and_then(|n| n.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let mut current = id.to_owned();
        let mut seen = BTreeSet::new();
        let mut aliases = Vec::new();
        loop {
            self.asset_reader_live()?;
            if seen.len() >= self.profile.query_rows || seen.len() >= self.profile.limits.depth {
                return Err(Error("RESOURCE_LIMIT"));
            }
            read_operation::step(&self.connection, current.len() + 32)?;
            if !seen.insert(current.clone()) {
                return Err(Error("VIRTUAL_ALIAS_CYCLE"));
            }
            let record = assets::registered_view(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &current,
            )?;
            if seen.len() == 1 {
                // Verify the complete registered dependency closure once. Every
                // subsequent hop is an exact immutable reference in that graph.
                read_operation::copy_value(&self.connection, self.profile, &record, 0)?;
                let parsed = asset::parse_record(&record, self.profile.limits)?;
                assets::validate_closure(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    &parsed,
                )?;
            }
            if record["record_type"] != "asset_binding" {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            let target = &record["payload"]["target"];
            let (kind, reference) = match target["kind"].as_str() {
                Some("PRODUCED") => ("PRODUCED", &target["producer_binding_id"]),
                Some("EXTERNAL") => ("EXTERNAL", &target["external_data_ref_id"]),
                Some("VIRTUAL") => ("VIRTUAL", &target["virtual_definition_id"]),
                _ => return Err(Error("CORRUPT_STORE")),
            };
            let reference = reference.as_str().ok_or(Error("CORRUPT_STORE"))?;
            let declaration = assets::registered_view(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                reference,
            )?;
            let strength = match declaration["record_type"].as_str() {
                Some("virtual_definition") => match declaration["payload"]["meaning"]["kind"]
                    .as_str()
                {
                    Some("ALIAS") => {
                        let next = declaration["payload"]["meaning"]["asset_binding_id"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?;
                        read_operation::step(&self.connection, next.len() + reference.len() + 64)?;
                        let mut hop = object!({"asset_binding":null,"virtual_definition_id":reference,"target_binding_id":next});
                        hop["asset_binding"] = record.into_owned(&self.connection)?;
                        aliases.push(hop);
                        current = next.to_owned();
                        continue;
                    }
                    Some("VIEW") => "OPAQUE_VIEW_NOT_EVALUATED",
                    _ => return Err(Error("CORRUPT_STORE")),
                },
                Some("external_data_ref") => {
                    match declaration["payload"]["read_binding"].as_str() {
                        Some("LOCATION_ONLY") => "MUTABLE_LOCATION_ONLY",
                        Some("DECLARED_VERSION") => "DECLARED_PINNING_UNVERIFIED",
                        Some("NATIVE_RESULT") => "NATIVE_MANAGED_RESULT",
                        _ => return Err(Error("CORRUPT_STORE")),
                    }
                }
                Some("producer_binding") => "PRODUCER_DECLARATION_NO_EXECUTION_SELECTED",
                _ => return Err(Error("ASSET_RECORD_KIND_MISMATCH")),
            };
            let mut terminal = object!({"kind":if kind=="VIRTUAL" {"VIEW"} else {kind},"asset_binding":null,"declaration":null,"reference_strength":strength});
            terminal["asset_binding"] = record.into_owned(&self.connection)?;
            terminal["declaration"] = declaration.into_owned(&self.connection)?;
            let mut result = object!({"scope":"REGISTERED_ASSET_BINDING_RESOLUTION","resolution_authority":"DECLARATION_ONLY","requested_binding_id":id,
                "alias_chain":[],"terminal":null,"materialization":"NOT_SELECTED","physical_availability":"NOT_EVALUATED","expiry":"NOT_EVALUATED","partition_translation":"NOT_EVALUATED",
                "execution":"NOT_STARTED","checks":"NOT_RUN","publication":"NOT_PUBLISHED","workspace":header["workspace_id"],"incarnation":header["incarnation"],"owner_generation":header["generation"],"profile_id":self.profile.profile_id,"cut_sequence":self.cut.to_string()});
            result["alias_chain"] = Value::Array(aliases);
            result["terminal"] = terminal;
            return Ok(result);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn profile() -> OperationalProfile {
        flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap()
    }

    fn registered(store: &mut Store<'_>, kind: &str, payload: Value, n: &mut usize) -> String {
        let record = asset::AssetPayload::parse(kind, &payload, store.profile.limits)
            .unwrap()
            .record(store.profile.limits)
            .unwrap();
        *n += 1;
        store
            .register_asset_record(&store.stamp(), &format!("command:r128:{n:032x}"), &record)
            .unwrap();
        record["record_id"].as_str().unwrap().into()
    }

    fn binding(store: &mut Store<'_>, name: &str, target: Option<&str>, n: &mut usize) -> String {
        let scope = object!({"name":["local"],"account_scope":"local","resource_scope":"local"});
        let key = registered(
            store,
            "asset_key",
            object!({"namespace":"test","path":[name]}),
            n,
        );
        let definition = registered(
            store,
            "asset_definition",
            object!({"asset_key_id":key,"revision":"1","kind":if target.is_some(){"VIRTUAL"}else{"EXTERNAL"},"description":"","owners":[],"tags":{},"partition_space_id":null,"inputs":[],"producer_names":[],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["local"]}),
            n,
        );
        let target = if let Some(target) = target {
            let virtual_id = registered(
                store,
                "virtual_definition",
                object!({"asset_key_id":key,"asset_definition_id":definition,"scope":scope,"meaning":{"kind":"ALIAS","asset_binding_id":target}}),
                n,
            );
            object!({"kind":"VIRTUAL","virtual_definition_id":virtual_id})
        } else {
            let external = registered(
                store,
                "external_data_ref",
                object!({"namespace":"test","account_scope":"local","resource_scope":"local","locator":"https://example.invalid/source","read_binding":"LOCATION_ONLY","version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"1","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null}),
                n,
            );
            object!({"kind":"EXTERNAL","external_data_ref_id":external})
        };
        registered(
            store,
            "asset_binding",
            object!({"asset_key_id":key,"asset_definition_id":definition,"scope":scope,"partition":null,"target":target}),
            n,
        )
    }

    #[test]
    fn virtual_resolution_retains_cut_deadline_work_rows_reply_and_fresh_retry() {
        let p = profile();
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .canonicalize()
            .unwrap()
            .join(format!(
                "virtual-resolution-{}",
                event_id("command").unwrap()
            ));
        initialize(&path, "command:r128:00000000000000000000000000000001", &p).unwrap();
        {
            let mut store = Store::open(&path, &p).unwrap();
            let mut n = 10;
            let leaf = binding(&mut store, "leaf", None, &mut n);
            let old = Snapshot::open(&path, &p).unwrap();
            let alias = binding(&mut store, "alias", Some(&leaf), &mut n);
            assert_eq!(
                old.resolve_asset_binding(&alias),
                Err(Error("CONTEXT_NOT_AT_CUT"))
            );
            let snapshot = Snapshot::open(&path, &p).unwrap();
            let before = state(&store.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            let work = read_operation::remaining_work(&snapshot.connection);
            let resolved = snapshot.resolve_asset_binding(&alias).unwrap();
            let cost = work - read_operation::remaining_work(&snapshot.connection);
            operation.finish(&snapshot.connection, Ok(())).unwrap();
            for left in [cost, cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&snapshot.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&snapshot.connection, work - left).unwrap();
                let result = snapshot.resolve_asset_binding(&alias);
                if left == cost {
                    assert_eq!(result.as_ref().unwrap(), &resolved);
                } else {
                    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                }
                let finished = operation.finish(&snapshot.connection, result);
                assert_eq!(finished.is_ok(), left == cost);
                assert_eq!(state(&store.connection).unwrap(), before);
            }
            assert_eq!(snapshot.resolve_asset_binding(&alias).unwrap(), resolved);
            let reply = canonical(&resolved, &p).unwrap().len();
            let mut exact = profile();
            exact.query_bytes = reply;
            assert_eq!(
                Snapshot::open(&path, &exact)
                    .unwrap()
                    .resolve_asset_binding(&alias)
                    .unwrap(),
                resolved
            );
            exact.query_bytes = reply - 1;
            assert_eq!(
                Snapshot::open(&path, &exact)
                    .unwrap()
                    .resolve_asset_binding(&alias),
                Err(Error("RESOURCE_LIMIT"))
            );
            let mut rows = profile();
            rows.query_rows = 1;
            assert_eq!(
                Snapshot::open(&path, &rows)
                    .unwrap()
                    .resolve_asset_binding(&alias),
                Err(Error("RESOURCE_LIMIT"))
            );
            // The existing closure quota includes key/definition/reference
            // records, not just the two binding hops in the returned chain.
            rows.query_rows = 8;
            assert_eq!(
                Snapshot::open(&path, &rows)
                    .unwrap()
                    .resolve_asset_binding(&alias)
                    .unwrap(),
                resolved
            );
            let mut expired = Snapshot::open(&path, &p).unwrap();
            expired.opened_at = Instant::now()
                - Duration::from_millis(p.limit("reader_lifetime_ms").unwrap() as u64 + 1);
            assert_eq!(
                expired.resolve_asset_binding(&alias),
                Err(Error("ARTIFACT_DEADLINE"))
            );
            assert_eq!(state(&store.connection).unwrap(), before);
        }
        std::fs::remove_dir_all(path).unwrap();
    }
}
