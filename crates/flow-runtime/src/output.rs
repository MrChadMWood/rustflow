//! Observed-exit composition for durable unreferenced blobs. Does not commit
//! output/result success or grant reuse/publication authority.
use crate::supervisor::ObservedExit;
use flow_model::Error;
use flow_store::{ArtifactStage, LaunchIntent, Store};
use serde_json::{Value, json};

impl ObservedExit {
    pub fn install_unreferenced_blob(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
        stage: ArtifactStage,
        expected: &str,
    ) -> Result<Value, Error> {
        if !self.successful() {
            return Err(Error("OUTPUT_PRODUCER_FAILED"));
        }
        let process = self.commit(store, launch)?;
        let blob = store.install_unreferenced_blob(stage, launch, expected)?;
        Ok(
            json!({"process_result":process,"blob":blob,"output_commit":"NOT_COMMITTED","reusable_result":false}),
        )
    }
}
