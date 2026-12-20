//! DB-host registrar composition: shared wire decoding and native pins only.

#[path = "db_host_registration.rs"]
pub(crate) mod db_host_registration;
#[path = "placement/config.rs"]
#[allow(dead_code, reason = "validate the wire shape without applying policy")]
mod placement;
#[path = "plan_invocation.rs"]
mod plan_invocation;
#[path = "recovery/prepared_ordinary/record.rs"]
mod prepared_record;
#[path = "wire.rs"]
#[allow(dead_code, reason = "reuse the ordinary plan parser without execution")]
mod wire;

// The shared plan parser's refusals; the registrar only validates the shape.
#[allow(dead_code, reason = "the registrar never renders plan-size refusals")]
enum Error {
    Child,
    Contract,
    Plan(Vec<wire::rules::Diagnostic>),
    Native,
    PlacementUnsupported,
    PlanTooLarge(usize),
    PlanLimitConfig,
    RouteTooLarge,
    BudgetsInvalid,
    BudgetsUnsupported,
}

type Result<T> = std::result::Result<T, Error>;
