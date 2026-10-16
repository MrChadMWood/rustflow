//! Bounded I/O adapter for the shared pure operational-profile validator.
use crate::header::read_bounded;
use flow_model::{
    Error,
    profile::{self, OperationalProfile},
};
use std::io::Read;

pub fn load(reader: impl Read, allow_candidate: bool) -> Result<OperationalProfile, Error> {
    profile::parse(&read_bounded(reader, 65536)?, allow_candidate)
}
