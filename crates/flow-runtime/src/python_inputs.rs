//! One shared pure reference projection; Store retains provenance authority.
pub(super) use flow_model::dispatch::{DispatchReferences, InvocationReferences};

#[cfg(test)]
#[path = "python_inputs_tests.rs"]
mod tests;
