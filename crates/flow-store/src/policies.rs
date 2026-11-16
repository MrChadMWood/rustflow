//! Read policy declarations without treating presence or an allow flag as authority.
use super::*;

pub(super) fn inspect(
    connection: &Connection,
    profile: &OperationalProfile,
    cut: i64,
    id: &str,
    role: &str,
    genesis_policy: &Value,
) -> Result<Value, Error> {
    let missing =
        || object!({"policy_id":id,"role":role,"status":"POLICY_NOT_FOUND","authorized":false});
    let sizes: Option<(i64,i64,i64,i64)> = connection.query_row("SELECT length(canonical_body),length(CAST(domain AS BLOB)),length(CAST(body_digest AS BLOB)),created_sequence FROM records WHERE record_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(db_error)?;
    let Some((length, domain_length, digest_length, sequence)) = sizes else {
        return Ok(missing());
    };
    if sequence > cut {
        return Ok(missing());
    }
    if sequence < 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    if length < 0
        || length as u64 > profile.limits.bytes as u64
        || !(1..=256).contains(&domain_length)
        || !(1..=256).contains(&digest_length)
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let (domain, major, bytes, digest): (String, i64, Vec<u8>, String) = connection
        .query_row(
            "SELECT domain,format_major,canonical_body,body_digest FROM records WHERE record_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .map_err(db_error)?;
    if major != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if domain != "policy" || identity::blob_digest(&bytes) != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    if canonical(&body, profile)? != bytes
        || identity::content_id("policy", &body, profile.limits)? != id
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let status = if body["kind"] == "EMPTY_GENESIS_ONLY" {
        if genesis_policy != id
            || sequence != 1
            || body != object!({"kind":"EMPTY_GENESIS_ONLY","profile_id":profile.profile_id})
        {
            return Err(Error("CORRUPT_STORE"));
        }
        "POLICY_ROLE_MISMATCH"
    } else if body["kind"] == flow_model::execution_policy::KIND
        || body["kind"] == flow_model::capture_policy::KIND
    {
        let summary_owner: (String, i64) = connection
            .query_row(
                "SELECT incarnation,owner_generation FROM facts WHERE sequence=?1",
                [cut],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        let owner = OwnerStamp {
            incarnation: summary_owner.0,
            generation: summary_owner.1,
        };
        context_records::read(
            connection,
            profile,
            &owner,
            cut,
            id,
            if body["kind"] == flow_model::capture_policy::KIND {
                context_records::Kind::CapturePolicy
            } else {
                context_records::Kind::ExecutionPolicy
            },
        )?;
        if (body["kind"] == flow_model::execution_policy::KIND && role == "TASK_EXECUTION")
            || (body["kind"] == flow_model::capture_policy::KIND && role == "SOURCE_CAPTURE")
        {
            "POLICY_PREREQUISITES_MATCHED"
        } else {
            "POLICY_ROLE_MISMATCH"
        }
    } else if body["kind"] == flow_model::approval::COMPILE_POLICY {
        flow_model::approval::validate_compile_policy(&body, profile.limits)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        // This policy has meaning only with a genuine compile approval and a
        // checked live owner. It cannot serve capture/expiry/execution roles.
        if role == "TRUSTED_COMPILE" {
            "APPROVAL_RECORD_REQUIRED"
        } else {
            "POLICY_ROLE_MISMATCH"
        }
    } else {
        "POLICY_SEMANTICS_UNSUPPORTED"
    };
    Ok(object!({"policy_id":id,"role":role,"status":status,"authorized":false}))
}

impl Store<'_> {
    pub fn register_task_execution_policy(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        flow_model::execution_policy::validate(record, self.profile)?;
        self.register_context_record(expected, intent, record, "policy")
    }
    pub fn register_source_capture_policy(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        flow_model::capture_policy::validate(record, self.profile)?;
        self.register_context_record(expected, intent, record, "policy")
    }
    pub(super) fn validate_existing_policy(
        &self,
        id: &str,
        kind: context_records::Kind,
    ) -> Result<(), Error> {
        let exists: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                [id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if exists {
            let cut = self
                .connection
                .query_row(
                    "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                    [],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            context_records::read(&self.connection, self.profile, &self.stamp, cut, id, kind)?;
        }
        Ok(())
    }
}

impl Snapshot<'_> {
    pub fn inspect_policy(&self, id: &str, role: &str) -> Result<Value, Error> {
        if !id.strip_prefix("policy:sha256:").is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }) {
            return Err(Error("INVALID_POLICY_ID"));
        }
        if ![
            "TASK_EXECUTION",
            "PLAN_EXPIRY",
            "SOURCE_CAPTURE",
            "PUBLICATION",
            "TRUSTED_COMPILE",
            "PROFILE",
            "PERFORMANCE",
            "DISTRIBUTION",
        ]
        .contains(&role)
        {
            return Err(Error("UNSUPPORTED_POLICY_ROLE"));
        }
        let operation = self.read_operation()?;
        let result = self.summary_fields().and_then(|summary| {
            inspect(
                &self.connection,
                self.profile,
                self.cut,
                id,
                role,
                &summary["genesis_policy_id"],
            )
        });
        let result = result.and_then(|data| {
            read_operation::response(self.profile, &data)?;
            Ok(data)
        });
        operation.finish(&self.connection, result)
    }
}
