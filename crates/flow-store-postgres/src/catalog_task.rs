//! Catalog-authorized submission for one exact, immutable task cut per intent.

use super::*;

impl PostgresTasks {
    /// Trusted catalog publisher only. Exact replay returns the same digest.
    /// Publication is independent of trigger evaluation and delivery.
    pub fn publish_catalog_task_cut(&self, cut: &CatalogTaskCut) -> Result<String, Error> {
        validate(!materialization::is_late_pin(&cut.output_contract))?;
        let digest = cut.digest().ok_or(Rejection::Invalid)?;
        self.command(|tx| {
            let inserted = tx.execute(
                "INSERT INTO flow_native_v1.catalog_task_cut (digest, task, definition, inputs, output_contract)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (digest) DO NOTHING",
                &[&digest, &cut.task, &cut.definition, &cut.inputs, &cut.output_contract],
            )?;
            // If another publisher committed during the wait, a fresh statement
            // sees its row. Never overwrite or accept different bytes.
            if inserted == 0 && read_cut(tx, &digest)?.as_ref() != Some(cut) {
                return Err(Rejection::Conflict.into());
            }
            Ok(digest)
        })
    }

    /// Persist the single READY task derived from the accepted run and its cut.
    /// `None` means the exact cut has not been published. Replay never resets
    /// task state, and planning does not acknowledge delivery.
    pub fn plan_catalog_trigger_task(
        &self,
        binding: &TriggerRun,
    ) -> Result<Option<Invocation>, Error> {
        let digest = binding.request.catalog_cut()?.ok_or(Rejection::Invalid)?;
        self.command(|tx| {
            self.lock_trigger_binding(tx, binding)?;
            let Some(task) = CatalogInvocation::load(tx, &binding.id, digest)? else {
                return Ok(None);
            };
            if !task.is_persisted(tx)? {
                let invocation = &task.invocation;
                let [run, rev, key] = params(&invocation.id);
                let inserted = tx.execute(
                    "INSERT INTO flow_native_v1.invocation
                     (run, revision, task, definition, inputs, output_contract, retry_safe, placement)
                     VALUES ($1, $2, $3, $4, $5, $6, false, $7)",
                    &[run, rev, key, &invocation.definition, &invocation.inputs,
                      &invocation.output_contract, &task.placement],
                )?;
                if inserted != 1 {
                    return Err(Error::Invariant);
                }
            }
            Ok(Some(task.invocation))
        })
    }
}

fn read_cut(tx: &mut Transaction<'_>, digest: &str) -> Result<Option<CatalogTaskCut>, Error> {
    tx.query_opt(
        "SELECT task, definition, inputs, output_contract FROM flow_native_v1.catalog_task_cut
         WHERE digest = $1",
        &[&digest],
    )?
    .map(|row| {
        Ok(CatalogTaskCut {
            task: row.try_get(0)?,
            definition: row.try_get(1)?,
            inputs: row.try_get(2)?,
            output_contract: row.try_get(3)?,
        })
    })
    .transpose()
}

pub(super) struct CatalogInvocation {
    invocation: Invocation,
    placement: Vec<u8>,
}

impl CatalogInvocation {
    pub(super) fn load(
        tx: &mut Transaction<'_>,
        run: &str,
        digest: &str,
    ) -> Result<Option<Self>, Error> {
        let Some(cut) = read_cut(tx, digest)? else {
            return Ok(None);
        };
        let invocation = cut.invocation(run).ok_or(Error::Invariant)?;
        if invocation.id.revision != digest
            || !invocation.is_valid()
            || materialization::is_late_pin(&invocation.output_contract)
        {
            return Err(Error::Invariant);
        }
        let placement = TaskPlacement {
            task: cut.task,
            capabilities: Default::default(),
        }
        .encode_for_submit()?;
        Ok(Some(Self {
            invocation,
            placement,
        }))
    }

    /// The caller holds the intent lock, serializing all submissions to this
    /// run. Workers may change state and epoch, but not these immutable facts.
    pub(super) fn is_persisted(&self, tx: &mut Transaction<'_>) -> Result<bool, Error> {
        let invocation = &self.invocation;
        let rows = tx.query(
            "SELECT run, revision, task, definition, inputs, output_contract,
                    retry_safe, placement, predecessors
             FROM flow_native_v1.invocation WHERE run = $1 LIMIT 2",
            &[&invocation.id.run],
        )?;
        match rows.as_slice() {
            [] => Ok(false),
            [row]
                if invocation_id(row) == invocation.id
                    && row.try_get::<_, &str>(3)? == invocation.definition
                    && row.try_get::<_, &str>(4)? == invocation.inputs
                    && row.try_get::<_, &str>(5)? == invocation.output_contract
                    && !row.try_get::<_, bool>(6)?
                    && row.try_get::<_, Option<&[u8]>>(7)? == Some(self.placement.as_slice())
                    && row.try_get::<_, Vec<String>>(8)?.is_empty() =>
            {
                Ok(true)
            }
            _ => Err(Rejection::Conflict.into()),
        }
    }
}
