//! Metadata-only observation across owner restart. Never returns execution authority.
use super::*;

impl Store<'_> {
    /// Record explicit service evidence in a workspace whose task admission is
    /// still held. Unlike ordinary Store::open, this does not require completion;
    /// unlike execution recovery, it returns no Store or renewed run segment.
    pub fn reconcile_external_effect_at(
        path: &Path,
        profile: &OperationalProfile,
        command: &str,
        operation_id: &str,
        certainty: EffectCertainty,
        evidence: &Value,
    ) -> Result<Value, Error> {
        admit(profile)?;
        canonical(evidence, profile)?;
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
        let operation = read_operation::Operation::begin_at_root(
            &connection,
            profile,
            &root,
            std::time::Instant::now(),
        )?;
        let validated = (|| {
            let view = read(
                &connection,
                profile,
                command,
                publication::cut(&connection)?,
            )?
            .ok_or(Error("EFFECT_NOT_FOUND"))?;
            if view["operation_id"] != operation_id || view["dispatch"].is_null() {
                return Err(Error("EFFECT_OBSERVATION_BINDING_MISMATCH"));
            }
            if evidence.as_object().is_none_or(|map| map.is_empty()) {
                return Err(Error("INVALID_EFFECT_OBSERVATION"));
            }
            Ok(())
        })();
        operation.finish(&connection, validated)?;
        // Acquiring a generation is its own native owner event, as in Store::open.
        // A failed observation may retain that event, but never alters a run
        // budget, admission, launch, reservation or completion.
        let current = acquire_generation(&root, &owner, &mut connection, profile)?;
        let mut observer = Store {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            stamp: current,
            owner_started: std::time::Instant::now(),
        };
        observer.reconcile_external_effect(command, operation_id, certainty, evidence)
    }
}
