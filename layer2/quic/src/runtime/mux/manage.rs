use dope::core::io::datagram::GsoLimits;
use dope::manifold::network::datagram;
use std::mem;

#[derive(Debug)]
pub struct NoServer;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GsoError {
    Unavailable,
}

pub(in crate::runtime) fn gso_limits() -> Result<GsoLimits, GsoError> {
    datagram::GSO_LIMITS
        .filter(|limits| limits.capacity().count() <= usize::from(u8::MAX))
        .ok_or(GsoError::Unavailable)
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Status {
    Complete,
    Pending,
}

#[derive(Default)]
pub(in crate::runtime) struct State {
    pub(in crate::runtime) shutting_down: bool,
    pub(in crate::runtime) admission_closed: bool,
    pub(in crate::runtime::mux) cursor: usize,
}

const _: () = assert!(mem::size_of::<State>() == 2 * mem::size_of::<usize>());
