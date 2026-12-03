//! Register the shared PostgreSQL test helpers once per runner test binary.

#[path = "../../../../flow-store-postgres/tests/support/renewal_ack.rs"]
pub(super) mod fixture;
#[path = "../../../../flow-store-postgres/tests/support/hold_commit.rs"]
pub(super) mod relay;
