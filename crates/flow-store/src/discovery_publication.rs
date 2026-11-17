//! Immutable discovery publication, not child-template sealing or admission.
use super::expansion_discovery::DiscoveryContext;
use super::*;
use flow_model::discovery::KeyedDiscovery;

const OPERATION: &str = "publish_keyed_discovery";
const KIND: &str = "KEYED_DISCOVERY_PUBLISHED";

fn require(root: &Root, profile: &OperationalProfile) -> Result<(), Error> {
    let header = header(root, profile)?.ok_or(Error("CORRUPT_STORE"))?;
    if header["record_contracts"]["required_contracts"].get(crate::storage_format::KEYED_DISCOVERY)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn build_record(
    prepared: &PreparedKeyedDiscovery,
    p: &OperationalProfile,
) -> Result<KeyedDiscovery, Error> {
    let summary = prepared.summary();
    KeyedDiscovery::new(
        prepared.producer(),
        prepared.input_names(),
        u64::try_from(summary.rows).map_err(|_| Error("RESOURCE_LIMIT"))?,
        [
            &summary.key_set_digest,
            &summary.order_digest,
            &summary.rows_digest,
        ],
        p.limits,
    )
}

fn request(id: &str, p: &OperationalProfile) -> Result<String, Error> {
    context_request_digest(OPERATION, id, p)
}

fn birth_intent(c: &Connection, birth: i64) -> Result<String, Error> {
    let length: i64 = c
        .query_row(
            "SELECT length(CAST(entity_id AS BLOB)) FROM facts WHERE sequence=?1 AND kind=?2",
            params![birth, KIND],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if !(1..=256).contains(&length) {
        return Err(Error("CORRUPT_STORE"));
    }
    c.query_row(
        "SELECT entity_id FROM facts WHERE sequence=?1 AND kind=?2",
        params![birth, KIND],
        |r| r.get(0),
    )
    .map_err(db_error)
}

fn fact_count(c: &Connection, intent: &str) -> Result<i64, Error> {
    c.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2)",
        params![intent, KIND],
        |r| r.get(0),
    )
    .map_err(db_error)
}

impl Store<'_> {
    /// Consume native preparation, revalidate exact producer/bytes under this
    /// operation, and atomically publish immutable discovery. No child permit.
    pub fn publish_keyed_discovery(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        prepared: PreparedKeyedDiscovery,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.publish_keyed_discovery_inner(expected, intent, prepared);
        operation.finish(&self.connection, result)
    }

    fn publish_keyed_discovery_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        prepared: PreparedKeyedDiscovery,
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        require(&self.root, self.profile)?;
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        let candidate = build_record(&prepared, profile)?;
        // Preparation carries no reusable operation lifetime or cross-workspace
        // authority. Reopen the authenticated producer and immutable file now.
        let producer = prepared.producer();
        declared_expansions::verify_discovery(
            &self.connection,
            profile,
            intent,
            producer,
            prepared.input_names(),
            Some(&self.stamp),
        )?;
        self._guard.verify(&self.root)?;
        let fresh = prepared.refresh(&DiscoveryContext {
            connection: &self.connection,
            profile,
            root: &self.root,
        })?;
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        if build_record(&fresh, profile)?.record() != candidate.record() {
            return Err(Error("DISCOVERY_BINDING_MISMATCH"));
        }
        let id = candidate.record()["record_id"]
            .as_str()
            .ok_or(Error("INVALID_DISCOVERY"))?;
        let digest = request(id, self.profile)?;
        // Absence must be authenticated too: an orphan fact cannot be repaired
        // into a second publication by silently reusing its missing intent.
        let authenticated = self.keyed_discovery(intent)?;
        if let Some(prior) = lookup(&self.connection, intent, &digest, self.profile)? {
            let authenticated = authenticated.ok_or(Error("CORRUPT_STORE"))?;
            if authenticated["receipt"] != prior || authenticated["record"] != *candidate.record() {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(authenticated);
        }
        let birth: Option<i64> = self
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_error)?;
        if let Some(birth) = birth {
            let first = birth_intent(&self.connection, birth)?;
            let prior = self
                .keyed_discovery(&first)?
                .ok_or(Error("CORRUPT_STORE"))?;
            if prior["record"] != *candidate.record() {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let (prior, count): (i64, i64) = tx
            .query_row(
                "SELECT last_sequence,record_count FROM workspace_header WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let receipt = object!({"intent_id":intent,"record_id":id,"incarnation":self.stamp.incarnation,
            "owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        let result = object!({"record":candidate.record(),"receipt":receipt});
        read_operation::response(self.profile, &result)?;
        let prepared_receipt = prepare_receipt(
            &tx,
            Intent {
                id: intent,
                operation: OPERATION,
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &receipt,
            self.profile,
        )?;
        let mut bytes = 0usize;
        let mut workspace = state(&tx)?;
        workspace["last_sequence"] = next.to_string().into();
        workspace["record_count"] = count
            .checked_add(i64::from(birth.is_none()))
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        read_operation::copy_value(&tx, self.profile, &workspace, 0)?;
        let workspace = identity::CanonicalValue::new(&workspace, write_limits(self.profile)?)?;
        read_operation::step(&tx, workspace.as_bytes().len())?;
        bytes = bytes
            .checked_add(workspace.as_bytes().len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for value in [
            candidate.record(),
            &candidate.record()["payload"],
            &receipt,
            &receipt,
            &result,
        ] {
            bytes = bytes
                .checked_add(canonical(value, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if bytes > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::commit_handoff(&tx)?;
        let inserted = insert_record(
            &tx,
            id,
            "discovery",
            &candidate.record()["payload"],
            next,
            self.profile,
        )?;
        fact(&tx, next, &self.stamp, intent, KIND, &receipt, self.profile)?;
        prepared_receipt.write(&tx)?;
        tx.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+?2 WHERE singleton=1", params![next, i64::from(inserted)]).map_err(db_error)?;
        projection_prepared(&tx, "workspace", next, &workspace)?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }

    /// Authenticated immutable publication plus current exact-byte availability.
    /// This does not acquire a writer transaction or grant a paging capability.
    pub fn keyed_discovery(&self, intent: &str) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            let result = DiscoveryReader {
                connection: &self.connection,
                profile: self.profile,
                root: &self.root,
            }
            .read(intent)?;
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
}

impl Snapshot<'_> {
    /// Passive authenticated discovery at the captured cut; no owner takeover.
    pub fn keyed_discovery(&self, intent: &str) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            let result = DiscoveryReader {
                connection: &self.connection,
                profile: self.profile,
                root: &self._root,
            }
            .read(intent)?;
            self._guard.verify(&self._root)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
}

pub(super) struct DiscoveryReader<'a> {
    pub(super) connection: &'a Connection,
    pub(super) profile: &'a OperationalProfile,
    pub(super) root: &'a Root,
}

impl<'a> DiscoveryReader<'a> {
    pub(super) fn read(&self, intent: &str) -> Result<Option<Value>, Error> {
        Ok(self.read_prepared(intent)?.map(|read| read.value))
    }
    pub(super) fn read_prepared(
        &self,
        intent: &str,
    ) -> Result<Option<VerifiedDiscovery<'a>>, Error> {
        self.read_prepared_with_producer(intent, None, None)
    }

    pub(super) fn read_prepared_with_producer(
        &self,
        intent: &str,
        supplied: Option<(
            std::sync::Arc<read_operation::CohortOrigin>,
            read_operation::ReadValue,
        )>,
        initial: Option<&WorkflowInitialView>,
    ) -> Result<Option<VerifiedDiscovery<'a>>, Error> {
        self.read_prepared_with_receipt(
            intent,
            supplied.map(|(origin, receipt)| (origin, workflows::TaskReceipt::Owned(receipt))),
            initial,
        )
    }

    pub(super) fn read_prepared_with_receipt(
        &self,
        intent: &str,
        supplied: Option<(
            std::sync::Arc<read_operation::CohortOrigin>,
            workflows::TaskReceipt,
        )>,
        initial: Option<&WorkflowInitialView>,
    ) -> Result<Option<VerifiedDiscovery<'a>>, Error> {
        read_operation::bind_root(self.connection, self.profile, self.root)?;
        valid_intent(intent)?;
        require(self.root, self.profile)?;
        let meta: Option<(bool, i64)> = self
            .connection
            .query_row(
                "SELECT operation=?2,committed_sequence FROM intents WHERE intent_id=?1",
                params![intent, OPERATION],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(db_error)?;
        let facts = fact_count(self.connection, intent)?;
        let Some((operation, sequence)) = meta else {
            return if facts == 0 {
                Ok(None)
            } else {
                Err(Error("CORRUPT_STORE"))
            };
        };
        if !operation {
            return Err(Error("INTENT_COLLISION"));
        }
        if facts != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        let receipt =
            file_outputs::read_fact(self.connection, self.profile, sequence, KIND, intent)?;
        let id = receipt["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if id.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        let sequence_text = sequence.to_string();
        if receipt["intent_id"] != intent
            || receipt["record_id"] != id
            || receipt["committed_sequence"].as_str() != Some(sequence_text.as_str())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let copied = lookup_registration_receipt(
            self.connection,
            intent,
            request(id, self.profile),
            OPERATION,
            sequence,
            self.profile,
        )?;
        if receipt != copied {
            return Err(Error("CORRUPT_STORE"));
        }
        let last: i64 = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if sequence <= 0 || sequence > last {
            return Err(Error("CORRUPT_STORE"));
        }
        let (length, birth, digest_length): (i64, i64, i64) = self.connection.query_row("SELECT length(canonical_body),created_sequence,length(CAST(body_digest AS BLOB)) FROM records WHERE record_id=?1 AND domain='discovery' AND format_major=1", [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
        if length < 0
            || length as u64 > self.profile.limits.bytes as u64
            || digest_length != 71
            || birth > sequence
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let birth_intent = birth_intent(self.connection, birth)?;
        if fact_count(self.connection, &birth_intent)? != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        let birth_receipt =
            file_outputs::read_fact(self.connection, self.profile, birth, KIND, &birth_intent)?;
        let birth_text = birth.to_string();
        if birth_receipt["record_id"] != id
            || birth_receipt["intent_id"] != birth_intent
            || birth_receipt["committed_sequence"].as_str() != Some(birth_text.as_str())
            || lookup_registration_receipt(
                self.connection,
                &birth_intent,
                request(id, self.profile),
                OPERATION,
                birth,
                self.profile,
            )? != birth_receipt
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let (bytes, stored_digest): (Vec<u8>, String) = self
            .connection
            .query_row(
                "SELECT canonical_body,body_digest FROM records WHERE record_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if identity::blob_digest(&bytes) != stored_digest {
            return Err(Error("CORRUPT_STORE"));
        }
        let payload = json::parse(&bytes, self.profile.limits)?;
        if canonical(&payload, self.profile)? != bytes {
            return Err(Error("CORRUPT_STORE"));
        }
        let record = object!({"schema_version":1,"record_type":"discovery","record_id":id,"payload":payload});
        KeyedDiscovery::parse(&record, self.profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        let producer = &record["payload"]["producer"];
        let names = record["payload"]["input_names"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .map(|n| n.as_str().map(str::to_owned).ok_or(Error("CORRUPT_STORE")))
            .collect::<Result<Vec<_>, _>>()?;
        let context = expansion_discovery::DiscoveryContext {
            connection: self.connection,
            profile: self.profile,
            root: self.root,
        };
        let command = producer["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let output = producer["output_name"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let prepared = if let Some((origin, receipt)) = supplied {
            context.prepare_from_receipt(command, output, &names, origin, receipt)?
        } else {
            context.prepare_keyed_discovery(command, output, &names)?
        };
        if build_record(&prepared, self.profile)?.record() != &record {
            return Err(Error("CORRUPT_STORE"));
        }
        let completion = producer["completion_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if completion >= birth {
            return Err(Error("CORRUPT_STORE"));
        }
        declared_expansions::verify_discovery_with_initial(
            self.connection,
            self.profile,
            intent,
            producer,
            &names,
            None,
            initial,
        )?;
        let result = object!({"record":record,"receipt":receipt});
        read_operation::response(self.profile, &result)?;
        Ok(Some(VerifiedDiscovery {
            value: result,
            prepared,
            sized_profile: self.profile,
        }))
    }
}

/// Freshly authenticated record plus its private, completely validated rows.
/// Neither this holder nor the spool is serialized or retained as authority
/// across native operations.
pub(super) struct VerifiedDiscovery<'a> {
    value: Value,
    prepared: PreparedKeyedDiscovery,
    // response() fully checked this exact immutable value/profile before return.
    // This is a non-owning sizing dependency, not current native authority.
    sized_profile: &'a OperationalProfile,
}

impl VerifiedDiscovery<'_> {
    pub(super) fn value(&self) -> &Value {
        &self.value
    }

    pub(super) fn prepared(&self) -> &PreparedKeyedDiscovery {
        &self.prepared
    }

    pub(super) fn into_parts(self) -> (Value, PreparedKeyedDiscovery) {
        (self.value, self.prepared)
    }

    pub(super) fn size_admitted_for(&self, profile: &OperationalProfile) -> bool {
        std::ptr::eq(self.sized_profile, profile)
    }
}
