use crate::{
    owner::{ContentGuard, Owner},
    path::Root,
    sqlite::{self, error as db_error},
};
use flow_model::{
    Error, definition, identity, json, profile::OperationalProfile, value::exact_fields,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde_json::{Value, json as object};
use std::{fs::File, io::Read, path::Path};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerStamp {
    pub incarnation: String,
    pub generation: i64,
}

fn event_id(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&bytes)))
}

fn valid_intent(intent: &str) -> Result<(), Error> {
    if !identity::is_event_id("command", intent) {
        return Err(Error("INVALID_INTENT"));
    }
    Ok(())
}

fn valid_event(domain: &str, value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|text| identity::is_event_id(domain, text))
}

fn admit(profile: &OperationalProfile) -> Result<(), Error> {
    if profile.selected_store != "SQLITE_WAL" {
        return Err(Error("UNSUPPORTED_STORE_BRANCH"));
    }
    if !cfg!(target_arch = "x86_64")
        || profile.target_identity != "EXPLORATORY_LINUX_X86_64_BTRFS_STORE"
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    let batch = profile.limit("transaction_batch_bytes")?;
    if profile.limit("metadata_batch_bytes")? < sqlite::SCHEMA.len()
        || batch < 8192
        || profile.limit("wal_growth_bytes")?
            < batch.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    sqlite::preflight()?;
    Ok(())
}

fn read_json(
    root: &Root,
    name: &str,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    root.read(name, profile.limits.bytes)?
        .map(|raw| json::parse(&raw, profile.limits))
        .transpose()
}

fn header(root: &Root, profile: &OperationalProfile) -> Result<Option<Value>, Error> {
    let Some(mut file) = root.open_file("format.json", false, false)? else {
        return Ok(None);
    };
    let mut prefix = [0; 5];
    file.read_exact(&mut prefix)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if &prefix != b"lf/1\n" {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let mut bytes = Vec::new();
    file.take(4097)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("STORAGE_IO"))?;
    if bytes.len() > 4096 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let data = json::parse(&bytes, profile.limits)?;
    exact_fields(
        data.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "schema_version",
            "schema_digest",
            "selected_store",
            "workspace_id",
            "incarnation",
            "profile_id",
        ],
    )?;
    if data["schema_version"] != 1
        || data["schema_digest"] != identity::blob_digest(sqlite::SCHEMA.as_bytes())
    {
        return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
    }
    if data["selected_store"] != "SQLITE_WAL" {
        return Err(Error("UNSUPPORTED_STORE_BRANCH"));
    }
    if !valid_event("workspace", &data["workspace_id"])
        || !valid_event("incarnation", &data["incarnation"])
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(data))
}

fn canonical(body: &Value, profile: &OperationalProfile) -> Result<Vec<u8>, Error> {
    identity::canonical(
        body,
        flow_model::Limits {
            bytes: profile.limit("transaction_batch_bytes")?,
            ..profile.limits
        },
    )
}

struct ReceiptMeta {
    request: String,
    length: i64,
    digest: String,
    operation: String,
    sequence: i64,
}

fn lookup(
    connection: &Connection,
    intent: &str,
    request: &str,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    let found = connection.query_row(
        "SELECT request_digest,length(receipt_body),receipt_digest,operation,committed_sequence FROM intents WHERE intent_id=?1", [intent],
        |row| Ok(ReceiptMeta { request:row.get(0)?,length:row.get(1)?,digest:row.get(2)?,operation:row.get(3)?,sequence:row.get(4)? })).optional().map_err(db_error)?;
    let Some(meta) = found else {
        return Ok(None);
    };
    if meta.request != request {
        return Err(Error("INTENT_COLLISION"));
    }
    if meta.length < 0 || meta.length as u64 > profile.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes: Vec<u8> = connection
        .query_row(
            "SELECT receipt_body FROM intents WHERE intent_id=?1",
            [intent],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if identity::blob_digest(&bytes) != meta.digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let data = json::parse(&bytes, profile.limits)?;
    let fields = match meta.operation.as_str() {
        "init" => &[
            "intent_id",
            "workspace_id",
            "incarnation",
            "genesis_event_id",
            "candidate_id",
            "committed_sequence",
            "owner_generation",
        ][..],
        "register_definition" => &[
            "intent_id",
            "record_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ][..],
        _ => return Err(Error("CORRUPT_STORE")),
    };
    exact_fields(data.as_object().ok_or(Error("CORRUPT_STORE"))?, fields)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let (incarnation, generation): (String, i64) = connection
        .query_row(
            "SELECT incarnation,owner_generation FROM facts WHERE sequence=?1",
            [meta.sequence],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(db_error)?;
    let expected_generation = generation.to_string();
    let expected_sequence = meta.sequence.to_string();
    if data["intent_id"] != intent
        || data["incarnation"] != incarnation
        || data["owner_generation"].as_str() != Some(expected_generation.as_str())
        || data["committed_sequence"].as_str() != Some(expected_sequence.as_str())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(data))
}

fn insert_record(
    connection: &Connection,
    id: &str,
    domain: &str,
    body: &Value,
    sequence: i64,
    profile: &OperationalProfile,
) -> Result<bool, Error> {
    let bytes = canonical(body, profile)?;
    let prior_length: Option<i64> = connection
        .query_row(
            "SELECT length(canonical_body) FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if prior_length.is_some_and(|length| length < 0 || length as u64 != bytes.len() as u64) {
        return Err(Error("IDENTITY_COLLISION"));
    }
    let prior: Option<Vec<u8>> = connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if let Some(prior) = prior {
        return if prior == bytes {
            Ok(false)
        } else {
            Err(Error("IDENTITY_COLLISION"))
        };
    }
    connection
        .execute(
            "INSERT INTO records VALUES(?1,?2,1,?3,?4,?5)",
            params![id, domain, bytes, identity::blob_digest(&bytes), sequence],
        )
        .map_err(db_error)?;
    Ok(true)
}

fn fact(
    connection: &Connection,
    sequence: i64,
    stamp: &OwnerStamp,
    entity: &str,
    kind: &str,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let bytes = canonical(body, profile)?;
    connection.execute("INSERT INTO facts VALUES(?1,?2,?3,?4,?5,?6,?7,?8,strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
        params![sequence,stamp.incarnation,stamp.generation,entity,kind,bytes,identity::blob_digest(&bytes),
                if sequence == 1 { None } else { Some(sequence - 1) }]).map_err(db_error)?;
    Ok(())
}

struct Intent<'a> {
    id: &'a str,
    operation: &'a str,
    request_digest: &'a str,
}

fn receipt(
    connection: &Connection,
    intent: Intent<'_>,
    incarnation: &str,
    sequence: i64,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let bytes = canonical(body, profile)?;
    connection
        .execute(
            "INSERT INTO intents VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![
                intent.id,
                incarnation,
                intent.operation,
                intent.request_digest,
                bytes,
                identity::blob_digest(&bytes),
                sequence
            ],
        )
        .map_err(db_error)?;
    Ok(())
}

fn projection(
    connection: &Connection,
    key: &str,
    sequence: i64,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    connection.execute("UPDATE read_projection_versions SET valid_to=?1 WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?2 AND valid_to IS NULL", params![sequence,key]).map_err(db_error)?;
    let bytes = canonical(body, profile)?;
    connection
        .execute(
            "INSERT INTO read_projection_versions VALUES('metadata','1',?1,?2,NULL,0,?3,?4)",
            params![key, sequence, bytes, identity::blob_digest(&bytes)],
        )
        .map_err(db_error)?;
    Ok(())
}

fn state(connection: &Connection) -> Result<Value, Error> {
    connection.query_row("SELECT workspace_id,incarnation,generation,head_acceptance,last_sequence,profile_id,record_count,accepted_event_count,candidate_output_count FROM workspace_header WHERE singleton=1 AND status='ACTIVE'", [], |row| {
        Ok(object!({"workspace_id":row.get::<_,String>(0)?,"incarnation":row.get::<_,String>(1)?,
            "generation":row.get::<_,i64>(2)?.to_string(),"head_acceptance":row.get::<_,String>(3)?,
            "last_sequence":row.get::<_,i64>(4)?.to_string(),"profile_id":row.get::<_,String>(5)?,
            "record_count":row.get::<_,i64>(6)?.to_string(),"accepted_event_count":row.get::<_,i64>(7)?.to_string(),"candidate_output_count":row.get::<_,i64>(8)?.to_string()}))
    }).map_err(db_error)
}

fn check_header(connection: &Connection, header: &Value) -> Result<(), Error> {
    let actual = state(connection)?;
    for name in ["workspace_id", "incarnation", "profile_id"] {
        if actual[name] != header[name] {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

fn stamp(connection: &Connection) -> Result<OwnerStamp, Error> {
    connection
        .query_row(
            "SELECT incarnation,generation FROM workspace_header WHERE singleton=1",
            [],
            |row| {
                Ok(OwnerStamp {
                    incarnation: row.get(0)?,
                    generation: row.get(1)?,
                })
            },
        )
        .map_err(db_error)
}

fn admit_write(
    root: &Root,
    connection: &Connection,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let reserve = profile
        .limit("transaction_batch_bytes")?
        .checked_mul(64)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    root.filesystem(reserve)?;
    let capacity = profile.limit("wal_growth_bytes")? as u64;
    let wal_bytes = || -> Result<u64, Error> {
        Ok(match root.open_file("metadata.sqlite-wal", false, false)? {
            Some(file) => file.metadata().map_err(|_| Error("STORAGE_IO"))?.len(),
            None => 0,
        })
    };
    if wal_bytes()?
        .checked_add(reserve as u64)
        .ok_or(Error("RESOURCE_LIMIT"))?
        > capacity
    {
        let _: (i64, i64, i64) = connection
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(db_error)?;
        if wal_bytes()?
            .checked_add(reserve as u64)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > capacity
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    Ok(())
}

/// Initialization phases expose no usable receipt until the format descriptor is
/// synchronized. The same phases are used by CLI and crash-boundary experiments.
pub struct Initializer<'a> {
    connection: Connection,
    _guard: ContentGuard,
    _owner: Owner,
    root: Root,
    profile: &'a OperationalProfile,
    request: Value,
    committed: Option<Value>,
}

impl<'a> Initializer<'a> {
    pub fn prepare(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        valid_intent(intent)?;
        admit(profile)?;
        let root = Root::open(path, true)?;
        root.filesystem(
            profile
                .limit("staging_bytes")?
                .checked_add(profile.limit("wal_growth_bytes")?)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let prior_header = header(&root, profile)?;
        let has_intent = root.open_file("init-request.json", false, false)?.is_some();
        let owner = Owner::acquire(&root, prior_header.is_none() && !has_intent)?;
        owner.verify(&root)?;
        let existing_header = header(&root, profile)?;
        let semantic = object!({"operation":"init","profile_id":profile.profile_id,"selected_store":"SQLITE_WAL","schema_digest":identity::blob_digest(sqlite::SCHEMA.as_bytes())});
        let digest = identity::blob_digest(&canonical(&semantic, profile)?);
        let request = if let Some(request) = read_json(&root, "init-request.json", profile)? {
            exact_fields(
                request.as_object().ok_or(Error("CORRUPT_STORE"))?,
                &[
                    "intent_id",
                    "request_digest",
                    "workspace_id",
                    "incarnation",
                    "genesis_event_id",
                ],
            )?;
            if request["intent_id"] != intent {
                return Err(Error("WORKSPACE_EXISTS"));
            }
            if request["request_digest"] != digest {
                return Err(Error("INTENT_COLLISION"));
            }
            if !valid_event("workspace", &request["workspace_id"])
                || !valid_event("incarnation", &request["incarnation"])
                || !valid_event("acceptance", &request["genesis_event_id"])
            {
                return Err(Error("CORRUPT_STORE"));
            }
            request
        } else {
            if existing_header.is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
            for entry in std::fs::read_dir(root.path("")).map_err(|_| Error("STORAGE_IO"))? {
                let entry = entry.map_err(|_| Error("STORAGE_IO"))?;
                if entry.file_name() != "owner.lock" {
                    return Err(Error("WORKSPACE_NOT_EMPTY"));
                }
            }
            let request = object!({"intent_id":intent,"request_digest":digest,"workspace_id":event_id("workspace")?,
                "incarnation":event_id("incarnation")?,"genesis_event_id":event_id("acceptance")?});
            root.install("init-request.json", &canonical(&request, profile)?)?;
            request
        };
        let guard = ContentGuard::shared(&root, existing_header.is_none())?;
        root.open_file("metadata.sqlite", true, true)?
            .ok_or(Error("STORAGE_IO"))?
            .sync_all()
            .map_err(|_| Error("STORAGE_IO"))?;
        root.sync()?;
        root.validate_database_files()?;
        let connection = sqlite::connect(
            &root.sqlite_path()?,
            profile,
            true,
            existing_header.is_none(),
        )?;
        if let Some(header) = existing_header {
            sqlite::validate_schema(&connection)?;
            check_header(&connection, &header)?;
        }
        Ok(Self {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            request,
            committed: None,
        })
    }

    pub fn commit(&mut self) -> Result<(), Error> {
        self._owner.verify(&self.root)?;
        if self.committed.is_some() {
            return Ok(());
        }
        let profile = self.profile;
        let request = &self.request;
        let intent = request["intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let digest = request["request_digest"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let count: i64 = self
            .connection
            .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
            .map_err(db_error)?;
        if count != 0 {
            sqlite::validate_schema(&self.connection)?;
            self.committed = Some(
                lookup(&self.connection, intent, digest, profile)?.ok_or(Error("CORRUPT_STORE"))?,
            );
            return Ok(());
        }
        let workspace = request["workspace_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let incarnation = request["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let genesis = request["genesis_event_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let stamp = OwnerStamp {
            incarnation: incarnation.to_owned(),
            generation: 1,
        };
        let policy = object!({"kind":"EMPTY_GENESIS_ONLY","profile_id":profile.profile_id});
        let policy_id = identity::content_id("policy", &policy, profile.limits)?;
        let candidate = object!({"workspace_id":workspace,"incarnation":incarnation,"base_acceptance_event":null,
            "definition_id":null,"environment_id":null,"result_set":[],"check_ids":[],"policy_id":policy_id});
        let candidate_id = identity::content_id("candidate", &candidate, profile.limits)?;
        let acceptance = object!({"workspace_id":workspace,"incarnation":incarnation,"parent_event":null,
            "candidate_id":candidate_id,"intent_id":intent,"intent_payload_digest":digest,"reason":"GENESIS","committed_sequence":"2"});
        let result = object!({"intent_id":intent,"workspace_id":workspace,"incarnation":incarnation,"genesis_event_id":genesis,
            "candidate_id":candidate_id,"committed_sequence":"2","owner_generation":"1"});
        let initial_view = object!({"workspace_id":workspace,"incarnation":incarnation,"generation":"1",
            "head_acceptance":genesis,"last_sequence":"2","profile_id":profile.profile_id,"record_count":"4","accepted_event_count":"1","candidate_output_count":"0"});
        let mut batch_bytes = 0_usize;
        for body in [
            &profile.payload,
            &policy,
            &candidate,
            &acceptance,
            request,
            &acceptance,
            &result,
            &initial_view,
        ] {
            batch_bytes = batch_bytes
                .checked_add(canonical(body, profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if batch_bytes > profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if profile.limit("transaction_batch_events")? < 2 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_write(&self.root, &self.connection, profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        tx.execute_batch(sqlite::SCHEMA).map_err(db_error)?;
        tx.execute(
            "INSERT INTO schema_info VALUES(1,1,'SQLITE_WAL',?1)",
            [identity::blob_digest(sqlite::SCHEMA.as_bytes())],
        )
        .map_err(db_error)?;
        fact(
            &tx,
            1,
            &stamp,
            workspace,
            "WORKSPACE_INITIALIZED",
            request,
            profile,
        )?;
        fact(
            &tx,
            2,
            &stamp,
            genesis,
            "GENESIS_ACCEPTED",
            &acceptance,
            profile,
        )?;
        insert_record(
            &tx,
            &profile.profile_id,
            "profile",
            &profile.payload,
            1,
            profile,
        )?;
        insert_record(&tx, &policy_id, "policy", &policy, 1, profile)?;
        insert_record(&tx, &candidate_id, "candidate", &candidate, 2, profile)?;
        insert_record(&tx, genesis, "acceptance", &acceptance, 2, profile)?;
        tx.execute(
            "INSERT INTO candidates VALUES(?1,NULL,?2,?3)",
            params![candidate_id, identity::blob_digest(b"[]"), policy_id],
        )
        .map_err(db_error)?;
        receipt(
            &tx,
            Intent {
                id: intent,
                operation: "init",
                request_digest: digest,
            },
            incarnation,
            2,
            &result,
            profile,
        )?;
        tx.execute(
            "INSERT INTO accepted_events VALUES(?1,?2,NULL,?3,?4,?5,'GENESIS',2)",
            params![genesis, incarnation, candidate_id, intent, digest],
        )
        .map_err(db_error)?;
        tx.execute(
            "INSERT INTO workspace_header VALUES(1,?1,?2,1,'ACTIVE',?3,2,?4,4,1,0)",
            params![workspace, incarnation, genesis, profile.profile_id],
        )
        .map_err(db_error)?;
        projection(&tx, "workspace", 2, &state(&tx)?, profile)?;
        tx.commit().map_err(db_error)?;
        self.committed = Some(result);
        Ok(())
    }

    pub fn finish(mut self) -> Result<Value, Error> {
        self.commit()?;
        self._owner.verify(&self.root)?;
        let data = state(&self.connection)?;
        let expected = object!({"schema_version":1,"schema_digest":identity::blob_digest(sqlite::SCHEMA.as_bytes()),
            "selected_store":"SQLITE_WAL","workspace_id":data["workspace_id"],"incarnation":data["incarnation"],"profile_id":self.profile.profile_id});
        match header(&self.root, self.profile)? {
            Some(existing) if existing != expected => return Err(Error("CORRUPT_STORE")),
            Some(_) => (),
            None => {
                let mut bytes = b"lf/1\n".to_vec();
                bytes.extend(canonical(&expected, self.profile)?);
                self.root.install("format.json", &bytes)?;
            }
        }
        self.root.sync()?;
        self.root.validate_database_files()?;
        let receipt = self.committed.take().ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        self.connection
            .close()
            .map_err(|(_, error)| db_error(error))?;
        self.root.sync()?;
        Ok(receipt)
    }
}

pub fn initialize(path: &Path, intent: &str, profile: &OperationalProfile) -> Result<Value, Error> {
    Initializer::prepare(path, intent, profile)?.finish()
}

pub struct Store<'a> {
    connection: Connection,
    _guard: ContentGuard,
    _owner: Owner,
    root: Root,
    profile: &'a OperationalProfile,
    stamp: OwnerStamp,
}

impl<'a> Store<'a> {
    pub fn open(path: &Path, profile: &'a OperationalProfile) -> Result<Self, Error> {
        admit(profile)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut connection = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
        sqlite::validate_schema(&connection)?;
        check_header(&connection, &header)?;
        let mut current = stamp(&connection)?;
        if current.generation < 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        current.generation = current
            .generation
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        admit_write(&root, &connection, profile)?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let prior: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        fact(
            &tx,
            next,
            &current,
            &current.incarnation,
            "OWNER_ACQUIRED",
            &object!({"generation":current.generation.to_string()}),
            profile,
        )?;
        tx.execute(
            "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
            params![current.generation, next],
        )
        .map_err(db_error)?;
        projection(&tx, "workspace", next, &state(&tx)?, profile)?;
        tx.commit().map_err(db_error)?;
        Ok(Self {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            stamp: current,
        })
    }

    pub fn stamp(&self) -> OwnerStamp {
        self.stamp.clone()
    }

    pub fn settings(&self) -> Result<Value, Error> {
        sqlite::settings(&self.connection)
    }

    pub fn register_definition(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        self._owner.verify(&self.root)?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        definition::validate(record, self.profile.limits)?;
        let id = record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        if identity::content_id("definition", &record["payload"], self.profile.limits)? != id {
            return Err(Error("IDENTITY_MISMATCH"));
        }
        let request = identity::blob_digest(&canonical(
            &object!({"operation":"register_definition","record_id":id,"profile_id":self.profile.profile_id}),
            self.profile,
        )?);
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if let Some(result) = lookup(&tx, intent, &request, self.profile)? {
            return Ok(result);
        }
        let prior: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let result = object!({"intent_id":intent,"record_id":id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        let mut next_state = state(&tx)?;
        next_state["last_sequence"] = next.to_string().into();
        let previous_count = next_state["record_count"]
            .as_str()
            .and_then(|text| text.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        next_state["record_count"] = previous_count
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        let mut batch_bytes = 0_usize;
        for body in [record, &record["payload"], &result, &result, &next_state] {
            batch_bytes = batch_bytes
                .checked_add(canonical(body, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if batch_bytes > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let inserted = insert_record(
            &tx,
            id,
            "definition",
            &record["payload"],
            next,
            self.profile,
        )?;
        if !inserted {
            next_state["record_count"] = previous_count.to_string().into();
        }
        fact(
            &tx,
            next,
            &self.stamp,
            id,
            "DEFINITION_REGISTERED",
            &result,
            self.profile,
        )?;
        receipt(
            &tx,
            Intent {
                id: intent,
                operation: "register_definition",
                request_digest: &request,
            },
            &self.stamp.incarnation,
            next,
            &result,
            self.profile,
        )?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1,record_count=record_count+?2 WHERE singleton=1",
            params![next,if inserted {1_i64} else {0}],
        )
        .map_err(db_error)?;
        projection(&tx, id, next, record, self.profile)?;
        projection(&tx, "workspace", next, &next_state, self.profile)?;
        tx.commit().map_err(db_error)?;
        self.root.validate_database_files()?;
        Ok(result)
    }
}

pub struct Snapshot<'a> {
    connection: Connection,
    _guard: ContentGuard,
    _root: Root,
    profile: &'a OperationalProfile,
    cut: i64,
    header: Value,
}
impl<'a> Snapshot<'a> {
    pub fn open(path: &Path, profile: &'a OperationalProfile) -> Result<Self, Error> {
        admit(profile)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut connection = sqlite::connect(&root.sqlite_path()?, profile, false, false)?;
        sqlite::validate_schema(&connection)?;
        let tx = connection.transaction().map_err(db_error)?;
        check_header(&tx, &header)?;
        let cut = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        Ok(Self {
            connection,
            _guard: guard,
            _root: root,
            profile,
            cut,
            header,
        })
    }

    pub fn summary(&self) -> Result<Value, Error> {
        let length: i64 = self.connection.query_row("SELECT length(body) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from<=?1 AND (valid_to IS NULL OR ?1<valid_to) ORDER BY valid_from DESC LIMIT 1",[self.cut],|row|row.get(0)).map_err(db_error)?;
        if length < 0 || length as u64 > self.profile.limits.bytes as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let (bytes,digest): (Vec<u8>,String) = self.connection.query_row("SELECT body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from<=?1 AND (valid_to IS NULL OR ?1<valid_to) ORDER BY valid_from DESC LIMIT 1",[self.cut],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
        if identity::blob_digest(&bytes) != digest {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut data = json::parse(&bytes, self.profile.limits)?;
        exact_fields(
            data.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &[
                "workspace_id",
                "incarnation",
                "generation",
                "head_acceptance",
                "last_sequence",
                "profile_id",
                "record_count",
                "accepted_event_count",
                "candidate_output_count",
            ],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        for field in ["workspace_id", "incarnation", "profile_id"] {
            if data[field] != self.header[field] {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let positive_counter = |value: &Value| -> Result<i64, Error> {
            let text = value.as_str().ok_or(Error("CORRUPT_STORE"))?;
            if text.starts_with('0') || !text.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error("CORRUPT_STORE"));
            }
            text.parse::<i64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or(Error("CORRUPT_STORE"))
        };
        if positive_counter(&data["last_sequence"])? != self.cut {
            return Err(Error("CORRUPT_STORE"));
        }
        let fact_generation: i64 = self
            .connection
            .query_row(
                "SELECT owner_generation FROM facts WHERE sequence=?1",
                [self.cut],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if positive_counter(&data["generation"])? != fact_generation {
            return Err(Error("CORRUPT_STORE"));
        }
        if positive_counter(&data["record_count"])? < 4
            || positive_counter(&data["accepted_event_count"])? < 1
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if data["candidate_output_count"] != "0" {
            positive_counter(&data["candidate_output_count"])?;
        }
        let head: String = self.connection.query_row("SELECT event_id FROM accepted_events WHERE committed_sequence<=?1 ORDER BY committed_sequence DESC LIMIT 1",[self.cut],|row|row.get(0)).map_err(db_error)?;
        if data["head_acceptance"] != head {
            return Err(Error("CORRUPT_STORE"));
        }
        data["selected_store"] = "SQLITE_WAL".into();
        data["genesis_policy_id"] = self.connection.query_row("SELECT c.policy_id FROM accepted_events a JOIN candidates c ON a.candidate_id=c.candidate_id WHERE a.reason='GENESIS' AND a.committed_sequence<=?1",[self.cut],|row|row.get::<_,String>(0)).map_err(db_error)?.into();
        data["read_cut"] = self.cut.to_string().into();
        data["engine"] = sqlite::preflight()?.as_json();
        Ok(data)
    }
}

pub fn inspect(path: &Path, profile: &OperationalProfile) -> Result<Value, Error> {
    Snapshot::open(path, profile)?.summary()
}
