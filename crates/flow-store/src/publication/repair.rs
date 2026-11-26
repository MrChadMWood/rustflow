//! Passive, one-member evidence composition; never a repair or reuse decision.
use super::*;

impl Snapshot<'_> {
    /// Inspect exact accepted membership and, when present, direct observed
    /// consumers at this snapshot's read cut under one inherited operation.
    /// The acceptance can predate that cut; consumers are not restricted to the
    /// acceptance event. Missing membership is not proof of invalid data.
    pub fn repair_member_evidence(
        &self,
        coverage_request: &Value,
        member_index: usize,
    ) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let coverage = self.partition_completeness(coverage_request)?;
            let count = coverage["expected_count"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            if member_index >= count {
                return Err(Error("PARTITION_MEMBER_NOT_FOUND"));
            }
            let covered = coverage["covered"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            let mut materialization = None;
            for item in covered {
                read_operation::step(&self.connection, 1)?;
                if item["member_index"].as_u64() == u64::try_from(member_index).ok() {
                    materialization = Some(
                        item["materialization_id"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                    );
                    break;
                }
            }
            let impact = materialization
                .map(|id| self.materialization_impact(id, None))
                .transpose()?;
            read_operation::step(&self.connection, 1024)?;
            let data = object!({
                "kind":"NATIVE_REPAIR_MEMBER_EVIDENCE_V1",
                "member_index":member_index,
                "membership":if materialization.is_some() {"ACCEPTED"} else {"MISSING"},
                "coverage":coverage,
                "direct_observed_impact":impact,
                "validity":"UNKNOWN",
                "availability":"NOT_ASSESSED",
                "repair_plan":"NOT_COMPUTED",
                "reuse":"NOT_ASSESSED",
                "repair_authorized":false,
                "publication":"NOT_PUBLISHED"
            });
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
