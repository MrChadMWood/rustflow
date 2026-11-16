//! Invocation-owned fixed-cardinality accounting. No labels, queue or background task.
use flow_model::Error;
use serde_json::{Value, json};

#[derive(Clone, Copy)]
#[repr(usize)]
pub enum Metric {
    Dispatches,
    WorkspaceOpens,
    PythonStarts,
    NetworkCalls,
    CloudClients,
    AsyncPools,
    BlockingPools,
    EssentialRecords,
    EssentialBytes,
}

pub struct OperationCounters {
    values: [u64; 9],
    essential_limit: u64,
    failed: bool,
}
impl OperationCounters {
    pub fn new(essential_limit: u64) -> Result<Self, Error> {
        if essential_limit == 0 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Self {
            values: [0; 9],
            essential_limit,
            failed: false,
        })
    }
    pub fn value(&self, metric: Metric) -> u64 {
        self.values[metric as usize]
    }
    pub fn failed(&self) -> bool {
        self.failed
    }
    pub fn add(&mut self, metric: Metric, amount: u64) -> Result<(), Error> {
        if matches!(metric, Metric::EssentialBytes | Metric::EssentialRecords) {
            return Err(Error("INVALID_COUNTER_ADMISSION"));
        }
        if self.failed {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let Some(next) = self.value(metric).checked_add(amount) else {
            self.failed = true;
            return Err(Error("RESOURCE_LIMIT"));
        };
        self.values[metric as usize] = next;
        Ok(())
    }
    /// Admit both the essential record and its bytes before changing either count.
    pub fn record_essential(&mut self, bytes: u64) -> Result<(), Error> {
        if self.failed || bytes == 0 {
            self.failed = true;
            return Err(Error("RESOURCE_LIMIT"));
        }
        let next_bytes = self.value(Metric::EssentialBytes).checked_add(bytes);
        let next_records = self.value(Metric::EssentialRecords).checked_add(1);
        match (next_bytes, next_records) {
            (Some(bytes), Some(records)) if bytes <= self.essential_limit => {
                self.values[Metric::EssentialBytes as usize] = bytes;
                self.values[Metric::EssentialRecords as usize] = records;
                Ok(())
            }
            _ => {
                self.failed = true;
                Err(Error("RESOURCE_LIMIT"))
            }
        }
    }
    pub fn snapshot(&self) -> Value {
        let mut result = json!({"failed":self.failed,
            "storage_bytes":std::mem::size_of::<Self>().to_string(),
            "essential_limit_bytes":self.essential_limit.to_string()});
        for (name, metric) in [
            ("dispatches", Metric::Dispatches),
            ("workspace_opens", Metric::WorkspaceOpens),
            ("python_starts", Metric::PythonStarts),
            ("network_calls", Metric::NetworkCalls),
            ("cloud_clients", Metric::CloudClients),
            ("async_pools", Metric::AsyncPools),
            ("blocking_pools", Metric::BlockingPools),
            ("essential_records", Metric::EssentialRecords),
            ("essential_bytes", Metric::EssentialBytes),
        ] {
            result[name] = self.value(metric).to_string().into();
        }
        result
    }
}
