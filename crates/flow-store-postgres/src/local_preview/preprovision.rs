//! Owner-provisioned first-run authority for the dedicated local JSON route.

use super::*;
use flow_model::ordinary_object::ObjectPlan;

impl PostgresTasks {
    /// Initialize the ordinary native schema and a single-use first-run pin
    /// together. The database must already exist and have no project schema.
    pub fn provision_local_json_preview(mut client: Client) -> Result<Deployment, Error> {
        let mut tx = transaction(&mut client)?;
        let empty = tx
            .query_one(
                "SELECT NOT EXISTS (
                 SELECT 1 FROM pg_namespace
                  WHERE nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast', 'public')
                    AND nspname NOT LIKE 'pg_temp_%' AND nspname NOT LIKE 'pg_toast_temp_%')
             AND NOT EXISTS (
                 SELECT 1 FROM pg_depend WHERE refclassid = 'pg_namespace'::regclass
                   AND refobjid = to_regnamespace('public'))
             AND NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname <> 'plpgsql')",
                &[],
            )?
            .try_get::<_, bool>(0)?;
        if !empty {
            return Err(Rejection::Conflict.into());
        }

        let deployment = rerun_target::initialize_preview(&mut tx, None)?;
        tx.batch_execute(
            "CREATE TABLE flow_native_v1.preprovisioned_json_v1 (
                 singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                 incarnation text COLLATE \"C\" NOT NULL
                   REFERENCES flow_native_v1.deployment_incarnation,
                 database_oid oid NOT NULL,
                 admitted boolean NOT NULL DEFAULT false
             )",
        )?;
        tx.execute(
            "INSERT INTO flow_native_v1.preprovisioned_json_v1 (incarnation, database_oid)
             SELECT $1, oid FROM pg_database WHERE datname = current_database()",
            &[&deployment.incarnation],
        )?;
        tx.commit()?;
        Ok(deployment)
    }

    /// Consume the exact first-run pin only if the ordinary native graph and
    /// all of its input pins commit. Never initialize, activate, or repair.
    pub fn launch_preprovisioned_local_json(
        mut client: Client,
        expected: Deployment,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: &OrdinaryInputBindings,
    ) -> Result<Self, Error> {
        // The pre-provisioned first run keeps the no-retry JSON route.
        validate(tasks.iter().all(|task| task.retry.is_none()))?;
        let plan = ordinary_object::ObjectPlanPins::local_json(
            &expected,
            tasks,
            objects,
            ManagedObjectStorage::LocalCas,
        )?;
        let mut tx = transaction(&mut client)?;
        require_preview_server(&mut tx)?;
        // Drain native writers before reading pristine state; block new ones
        // until the first-run pin and plan are committed together.
        if !restore::lock_deployment(&mut tx, &expected)? {
            return Err(Rejection::Inactive.into());
        }
        require_preview(&mut tx, &expected)?;
        consume_pin(&mut tx, &expected)?;
        ordinary_object::submit_local_json_in(&mut tx, plan, Some(inputs))?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment: expected,
            object_storage: Default::default(),
            report: Default::default(),
        })
    }
}

fn consume_pin(tx: &mut Transaction<'_>, expected: &Deployment) -> Result<(), Error> {
    let pristine = has_pin_table(tx)?
        && tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.placement_head
                         WHERE singleton AND revision IS NULL AND NOT installed_preview)
            AND NOT EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id <> $1)
            AND EXISTS (SELECT 1 FROM flow_native_v1.local_preview_v1
                         WHERE singleton AND NOT linked AND NOT ordinary_inputs_sealed
                           AND ordinary_input_bindings IS NULL
                           AND run_cancel_requested_ms IS NULL)",
                &[&expected.incarnation],
            )?
            .try_get::<_, bool>(0)?;
    if !pristine {
        return Err(Rejection::Conflict.into());
    }
    if tx.execute(
        "UPDATE flow_native_v1.preprovisioned_json_v1 SET admitted = true
          WHERE singleton AND incarnation = $1 AND NOT admitted
            AND database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())",
        &[&expected.incarnation],
    )? != 1
    {
        return Err(Rejection::Conflict.into());
    }

    // Check all other native tables, including standalone registrations that
    // do not require invocations. Quote names in the catalog and bound the
    // statement; every branch only probes for a first row.
    let tables = tx.query(
        "SELECT format('SELECT 1 FROM flow_native_v1.%I LIMIT 1', relname),
                relkind = 'r' AND relpersistence = 'p'
           FROM pg_class WHERE relnamespace = 'flow_native_v1'::regnamespace
            AND relkind IN ('r', 'p', 'v', 'm', 'f')
            AND relname NOT IN ('deployment', 'deployment_incarnation', 'placement_head',
                                'local_preview_v1', 'preprovisioned_json_v1')
          ORDER BY relname LIMIT 65",
        &[],
    )?;
    if tables.is_empty() || tables.len() > 64 {
        return Err(Error::UnsupportedFormat);
    }
    let mut probes = Vec::with_capacity(tables.len());
    for table in tables {
        if !table.try_get::<_, bool>(1)? {
            return Err(Error::UnsupportedFormat);
        }
        probes.push(format!("({})", table.try_get::<_, &str>(0)?));
    }
    let occupied = tx
        .query_one(
            &format!("SELECT EXISTS ({})", probes.join(" UNION ALL ")),
            &[],
        )?
        .try_get::<_, bool>(0)?;
    if occupied {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn has_pin_table(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_class
                         WHERE oid = to_regclass('flow_native_v1.preprovisioned_json_v1')
                           AND relkind = 'r' AND relpersistence = 'p')",
            &[],
        )?
        .try_get(0)?)
}

/// Resolve the selected identity even after ordinary local JSON admission.
/// This passive read does not check eligibility or broaden restore authority.
pub(super) fn status(tx: &mut Transaction<'_>) -> Result<Option<(Deployment, bool)>, Error> {
    if !has_pin_table(tx)? {
        return Ok(None);
    }
    require_preview_server(tx)?;
    let (deployment, active) = preview_identity(tx)?;
    if tx.query_opt(
        "SELECT 1 FROM flow_native_v1.preprovisioned_json_v1 WHERE singleton AND incarnation = $1
            AND database_oid = (SELECT oid FROM pg_database WHERE datname = current_database())",
        &[&deployment.incarnation],
    )?.is_none() {
        return Err(Error::UnsupportedFormat);
    }
    Ok(Some((deployment, active)))
}
